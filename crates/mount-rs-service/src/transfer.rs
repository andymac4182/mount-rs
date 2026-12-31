//! Server-wide transfer admission. Charges cover wire buffers, decoded JSON,
//! transient request copies and queued response bytes. Provider caches and
//! provider-returned metadata are separate from this bound, as is QUIC's
//! explicitly configured receive window.
use bytes::Bytes;
use mesh_cache::budget::{Capacity, Charge};
use mount_rs_core::diagnostics::profile::{Event, Span};
use mount_rs_remote_protocol::{
    FrameError, Message, OperationName,
    binary::{self, Header, Kind},
};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{
    io::AsyncWrite,
    sync::{OwnedSemaphorePermit, Semaphore},
};

const SMALL_CONTROL_BYTES: usize = 64 * 1024;
const JSON_EXPANSION: usize = 64;
const IO_METADATA_OVERHEAD: usize = 256;
// Bound a burst across many connections. Per-connection and byte limits
// still reject excess immediately, before an unbounded body can be read.
const OPERATION_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Independent ingress and egress capacities, shared across all connections.
/// Small control envelopes have reserved capacity so renewal can progress
/// while raw I/O or large generic control transfers saturate data admission.
#[derive(Clone, Copy, Debug)]
pub struct RemoteTransferLimits {
    pub data_bytes: usize,
    pub control_bytes: usize,
    pub active_data_operations: usize,
    pub active_control_operations: usize,
}
impl Default for RemoteTransferLimits {
    fn default() -> Self {
        Self {
            data_bytes: 1024 * 1024 * 1024,
            control_bytes: 64 * 1024 * 1024,
            active_data_operations: 64,
            active_control_operations: 32,
        }
    }
}
impl RemoteTransferLimits {
    pub fn validate(self) -> Result<(), &'static str> {
        if self.data_bytes < json_charge(binary::MAX_CONTROL_BYTES)
            || self.data_bytes > u32::MAX as usize
        {
            return Err("data_bytes must admit the maximum generic control charge and fit u32");
        }
        if self.control_bytes < json_charge(SMALL_CONTROL_BYTES)
            || self.control_bytes > u32::MAX as usize
        {
            return Err("control_bytes must admit a 64KiB control charge and fit u32");
        }
        if !(1..=16_384).contains(&self.active_data_operations)
            || !(1..=16_384).contains(&self.active_control_operations)
        {
            return Err("active transfer operation limits must be in 1..=16384");
        }
        Ok(())
    }
}

// Value is 32 bytes on supported 64-bit targets. The factor also covers
// Vec growth, object nodes, a decoded request clone, serialized Vec growth,
// and the wire body. Numeric arrays cost much more than raw byte payloads.
// The additional raw allowance covers the generic JSON operation
// dispatch's transient decoded byte vector (generic controls remain supported).
fn json_charge(length: usize) -> usize {
    length
        .saturating_mul(JSON_EXPANSION)
        .saturating_add(binary::MAX_IO_BYTES + binary::HEADER_BYTES)
}

fn ingress_json_charge(length: usize) -> usize {
    // Numeric arrays and base64 both occupy at least one wire byte per
    // decoded byte. A small request therefore never needs the full 1 MiB
    // transient input allowance. Read buffers are reserved on egress.
    if length <= SMALL_CONTROL_BYTES {
        length * JSON_EXPANSION + SMALL_CONTROL_BYTES + binary::HEADER_BYTES
    } else {
        json_charge(length)
    }
}
fn saturated() -> FrameError {
    FrameError::Io(std::io::Error::new(
        std::io::ErrorKind::WouldBlock,
        "transfer admission saturated",
    ))
}
// These quotas reject excess immediately. A semaphore would lock its waiter
// list on each release even though no task may ever queue for these units.
// Operation slots below still need a fair queue and a deadline.
fn take(pool: &Arc<Capacity>, units: usize) -> Result<Charge, FrameError> {
    u32::try_from(units).map_err(|_| FrameError::InvalidLength)?;
    pool.try_charge(units).ok_or_else(saturated)
}

pub(crate) struct Budgets {
    ingress_data: Arc<Capacity>,
    ingress_control: Arc<Capacity>,
    egress_data: Arc<Capacity>,
    egress_control: Arc<Capacity>,
    data_operations: Arc<Semaphore>,
    control_operations: Arc<Semaphore>,
    wait_for_slot: bool,
}
pub(crate) struct Admission {
    _bytes: Charge,
    _operation: OwnedSemaphorePermit,
    _connection_operation: Option<Charge>,
    control: bool,
}
impl Budgets {
    pub(crate) fn new(limits: RemoteTransferLimits) -> Self {
        Self {
            ingress_data: Arc::new(Capacity::new(limits.data_bytes)),
            ingress_control: Arc::new(Capacity::new(limits.control_bytes)),
            egress_data: Arc::new(Capacity::new(limits.data_bytes)),
            egress_control: Arc::new(Capacity::new(limits.control_bytes)),
            data_operations: Arc::new(Semaphore::new(limits.active_data_operations)),
            control_operations: Arc::new(Semaphore::new(limits.active_control_operations)),
            wait_for_slot: true,
        }
    }
    pub(crate) fn fail_fast(mut self) -> Self {
        self.wait_for_slot = false;
        self
    }

    async fn operation_slot(&self, control: bool) -> Result<OwnedSemaphorePermit, FrameError> {
        let (pool, event) = if control {
            (&self.control_operations, Event::ControlAdmissionWait)
        } else {
            (&self.data_operations, Event::DataAdmissionWait)
        };
        if let Ok(permit) = pool.clone().try_acquire_owned() {
            return Ok(permit);
        }
        if !self.wait_for_slot {
            return Err(saturated());
        }
        // Count only queued requests. Units count waits that hit the deadline.
        let mut wait = Span::new(event);
        match tokio::time::timeout(OPERATION_WAIT, pool.clone().acquire_owned()).await {
            Ok(result) => result.map_err(|_| saturated()),
            Err(_) => {
                wait.set_units(1);
                Err(saturated())
            }
        }
    }

    pub(crate) async fn ingress(
        &self,
        header: Header,
        connection: &Arc<Capacity>,
    ) -> Result<Admission, FrameError> {
        Header::new(
            header.kind,
            header.request_id,
            header.control_len,
            header.payload_len,
            header.count,
        )?;
        if !matches!(header.kind, Kind::Control | Kind::Read | Kind::Write) {
            return Err(FrameError::InvalidLength);
        }
        let control = header.kind == Kind::Control && header.control_len <= SMALL_CONTROL_BYTES;
        // Count waiting data streams towards the connection limit so a
        // saturated peer still has transport credit to open a renewal.
        let connection_operation = if control {
            None
        } else {
            Some(take(connection, 1)?)
        };
        let operation = self.operation_slot(control).await?;
        let bytes = if header.kind == Kind::Control {
            ingress_json_charge(header.control_len)
        } else {
            // IoRequest contains fixed scalar fields and a drive-id string;
            // retain metadata wire plus decoded strings and the raw body.
            header
                .control_len
                .saturating_mul(2)
                .saturating_add(header.payload_len)
                .saturating_add(IO_METADATA_OVERHEAD)
        };
        let permit = take(
            if control {
                &self.ingress_control
            } else {
                &self.ingress_data
            },
            bytes,
        )?;
        Ok(Admission {
            _bytes: permit,
            _operation: operation,
            _connection_operation: connection_operation,
            control,
        })
    }
    // Classify small generic envelopes after parsing, then move their ingress
    // bytes and operation into the data lane before dispatch. Completed data
    // requests therefore never retain renewal's reserved control capacity.
    pub(crate) async fn request_operation(
        &self,
        admission: Admission,
        connection: &Arc<Capacity>,
    ) -> Result<Admission, FrameError> {
        if !admission.control {
            return Ok(admission);
        }
        let connection_operation = take(connection, 1)?;
        let bytes = take(&self.ingress_data, admission._bytes.amount())?;
        // The decoded request is charged continuously. Release *both*
        // control permits before waiting behind any data operations.
        drop(admission);
        Ok(Admission {
            _operation: self.operation_slot(false).await?,
            _bytes: bytes,
            _connection_operation: Some(connection_operation),
            control: false,
        })
    }
    pub(crate) fn egress(&self, control: bool, bytes: usize) -> Result<Charge, FrameError> {
        take(
            if control {
                &self.egress_control
            } else {
                &self.egress_data
            },
            bytes,
        )
    }
    #[cfg(test)]
    async fn acquire(&self, control: bool, bytes: usize) -> Result<Charge, FrameError> {
        take(
            if control {
                &self.ingress_control
            } else {
                &self.ingress_data
            },
            bytes,
        )
    }
}

pub(crate) struct ResponseReservation {
    pub(crate) wire_limit: usize,
    pub(crate) charge: usize,
    pub(crate) control: bool,
}
impl ResponseReservation {
    pub(crate) fn io(length: usize) -> Self {
        Self {
            wire_limit: length.saturating_add(128),
            charge: length.saturating_mul(3).saturating_add(256),
            control: false,
        }
    }
    pub(crate) fn message(message: &Message) -> Self {
        // The server's only non-request replies are a fixed-size hello
        // (32 hex digits), renewal or denial. No token is echoed.
        let control = !matches!(message, Message::Request { .. });
        let mut wire = if control { 1024 } else { SMALL_CONTROL_BYTES };
        let mut charge = json_charge(wire);
        if let Message::Request { operation, .. } = message {
            match operation.name {
                OperationName::BranchWorker => {
                    // Only these replies contain a (single) large base64 string.
                    // A PUT responds with at most MAX_BATCH 65-byte IDs. Reserving
                    // a full arbitrary JSON tree for every PUT prevents even two
                    // concurrent block writes with the default data budget.
                    use mount_rs_remote_protocol::worker::{MAX_BLOCK_BYTES, PART_BYTES};
                    let payload = match operation.body.get("op").and_then(serde_json::Value::as_str)
                    {
                        Some("get") => MAX_BLOCK_BYTES,
                        Some("load" | "continue" | "load_paged" | "continue_paged") => PART_BYTES,
                        _ => 0,
                    };
                    let encoded = payload.div_ceil(3) * 4;
                    wire += encoded;
                    // Decoded data, encoding, Value and serializer growth.
                    charge += 8 * encoded;
                }
                OperationName::BranchControl
                | OperationName::ReaddirBounded
                | OperationName::Readlink
                | OperationName::GuardedRead => {
                    wire = binary::MAX_CONTROL_BYTES;
                    charge = json_charge(wire);
                }
                OperationName::HandleRead => {
                    let length = operation
                        .body
                        .get("length")
                        .and_then(serde_json::Value::as_u64)
                        .and_then(|n| usize::try_from(n).ok())
                        .unwrap_or(0)
                        .min(binary::MAX_IO_BYTES);
                    wire = length.saturating_mul(4).saturating_add(1024);
                    charge = length.saturating_mul(80).saturating_add(json_charge(1024));
                }
                _ => {}
            }
        }
        Self {
            wire_limit: wire.saturating_add(binary::HEADER_BYTES),
            charge,
            control,
        }
    }
}

struct ChargedBytes {
    bytes: Vec<u8>,
    _permit: Charge,
}
impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
pub(crate) fn charged_bytes(bytes: Vec<u8>, mut permit: Charge) -> Bytes {
    // Serialization is complete and its transients are gone. Keep the
    // actual allocation charged, including spare Vec capacity, until ACK.
    let retained = bytes.capacity().saturating_add(IO_METADATA_OVERHEAD);
    permit.shrink_to(retained);
    // Quinn retains owned Bytes chunks for queued/retransmitted data. Every
    // slice/clone shares this owner, releasing the permit only with the last
    // chunk, including cancellation and connection teardown.
    Bytes::from_owner(ChargedBytes {
        bytes,
        _permit: permit,
    })
}

pub(crate) struct ResponseBuffer {
    pub(crate) bytes: Vec<u8>,
    limit: usize,
}
impl ResponseBuffer {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }
}
impl AsyncWrite for ResponseBuffer {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if data.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Poll::Ready(Err(std::io::Error::other("response reservation limit")));
        }
        self.bytes.extend_from_slice(data);
        Poll::Ready(Ok(data.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_charges_cannot_overdraw_and_release_only_what_they_hold() {
        let budget = Arc::new(Capacity::new(13));
        let start = std::sync::Barrier::new(16);
        let mut held = std::thread::scope(|scope| {
            let jobs: Vec<_> = (0..16)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        budget.try_charge(3)
                    })
                })
                .collect();
            jobs.into_iter()
                .filter_map(|job| job.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(held.len(), 4);
        assert_eq!(budget.available(), 1);
        assert!(budget.try_charge(2).is_none());
        assert!(budget.try_charge(usize::MAX).is_none());
        held[0].shrink_to(1);
        held[0].shrink_to(3);
        let last = budget.try_charge(3).unwrap();
        assert_eq!(budget.available(), 0);
        drop(held);
        assert_eq!(budget.available(), 10);
        drop(last);
        assert_eq!(budget.available(), 13);
    }

    #[tokio::test]
    async fn saturation_keeps_control_credit_and_cancellation_returns_credit() {
        let budgets = Budgets::new(RemoteTransferLimits::default());
        let full = budgets
            .ingress_data
            .try_charge(RemoteTransferLimits::default().data_bytes)
            .unwrap();
        assert!(budgets.ingress_data.try_charge(1).is_none());
        let control = budgets.acquire(true, 1024).await.unwrap();
        drop(control);
        drop(full);
        assert!(budgets.ingress_data.try_charge(1).is_some());
    }
    #[tokio::test]
    async fn queued_bytes_retain_credit_until_last_slice_is_dropped() {
        let budgets = Budgets::new(RemoteTransferLimits::default());
        let before = budgets.egress_control.available();
        let permit = budgets.egress_control.try_charge(4096).unwrap();
        let mut data = Vec::with_capacity(2048);
        data.resize(1024, 1);
        let retained = data.capacity() + IO_METADATA_OVERHEAD;
        let bytes = charged_bytes(data, permit);
        let queued = bytes.slice(512..);
        drop(bytes);
        assert_eq!(budgets.egress_control.available(), before - retained);
        drop(queued);
        assert_eq!(budgets.egress_control.available(), before);
    }
    #[test]
    fn generic_numeric_array_charge_accounts_decoded_values_and_transients() {
        let length = 1024 * 1024;
        assert!(json_charge(2 * length + 2) >= 32 * length + 2 * length + length);
        assert!(json_charge(usize::MAX) == usize::MAX);
    }
    #[tokio::test]
    async fn raw_body_and_generic_value_admission_charge_distinct_representations() {
        let budgets = Budgets::new(RemoteTransferLimits::default());
        let connection = Arc::new(Capacity::new(1));
        let raw = Header::new(
            Kind::Write,
            1,
            binary::MAX_IO_CONTROL_BYTES,
            binary::MAX_IO_BYTES,
            0,
        )
        .unwrap();
        let before = budgets.ingress_data.available();
        let permit = budgets.ingress(raw, &connection).await.unwrap();
        assert_eq!(
            before - budgets.ingress_data.available(),
            binary::MAX_IO_BYTES + 2 * binary::MAX_IO_CONTROL_BYTES + IO_METADATA_OVERHEAD
        );
        drop(permit);
        let generic = Header::new(Kind::Control, 0, binary::MAX_CONTROL_BYTES, 0, 0).unwrap();
        let permit = budgets.ingress(generic, &connection).await.unwrap();
        assert_eq!(
            before - budgets.ingress_data.available(),
            json_charge(binary::MAX_CONTROL_BYTES)
        );
        drop(permit);
        assert_eq!(budgets.ingress_data.available(), before);
    }
    #[tokio::test(start_paused = true)]
    async fn global_operation_and_egress_saturation_leave_control_lane_available() {
        let connection = Arc::new(Capacity::new(2));
        let budgets = Budgets::new(RemoteTransferLimits {
            active_data_operations: 1,
            ..RemoteTransferLimits::default()
        });
        let data = Header::new(
            Kind::Read,
            1,
            binary::MAX_IO_CONTROL_BYTES,
            0,
            binary::MAX_IO_BYTES,
        )
        .unwrap();
        let held = budgets.ingress(data, &connection).await.unwrap();
        let start = tokio::time::Instant::now();
        assert!(budgets.ingress(data, &connection).await.is_err());
        assert!(start.elapsed() >= OPERATION_WAIT);
        assert_eq!(connection.available(), 1);
        let control = Header::new(Kind::Control, 0, 128, 0, 0).unwrap();
        let renewal = budgets.ingress(control, &connection).await.unwrap();
        let egress = budgets
            .egress(false, RemoteTransferLimits::default().data_bytes)
            .unwrap();
        assert!(budgets.egress(false, 1).is_err());
        let hello = budgets.egress(true, 1024).unwrap();
        drop((held, renewal, egress, hello));
        assert!(budgets.ingress(data, &connection).await.is_ok());
    }
    #[tokio::test(start_paused = true)]
    async fn explicit_transfer_limits_preserve_immediate_rejection() {
        let budgets = Budgets::new(RemoteTransferLimits {
            active_data_operations: 1,
            active_control_operations: 1,
            ..RemoteTransferLimits::default()
        })
        .fail_fast();
        let start = tokio::time::Instant::now();
        for control in [true, false] {
            let held = budgets.operation_slot(control).await.unwrap();
            assert!(budgets.operation_slot(control).await.is_err());
            assert_eq!(start.elapsed(), std::time::Duration::ZERO);
            drop(held);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queued_raw_header_holds_a_connection_slot_and_no_body_credit() {
        let limits = RemoteTransferLimits {
            active_data_operations: 1,
            ..RemoteTransferLimits::default()
        };
        let budgets = Budgets::new(limits);
        let other = Arc::new(Capacity::new(1));
        let connection = Arc::new(Capacity::new(1));
        let raw = Header::new(
            Kind::Write,
            1,
            binary::MAX_IO_CONTROL_BYTES,
            binary::MAX_IO_BYTES,
            0,
        )
        .unwrap();
        let held = budgets.ingress(raw, &other).await.unwrap();
        let remaining = budgets.ingress_data.available();
        let mut waiting = Box::pin(budgets.ingress(raw, &connection));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("global data bound exceeded"),
            () = std::future::ready(()) => {}
        }
        assert_eq!(connection.available(), 0);
        assert_eq!(budgets.ingress_data.available(), remaining);
        let start = tokio::time::Instant::now();
        assert!(budgets.ingress(raw, &connection).await.is_err());
        let control = Header::new(Kind::Control, 0, 128, 0, 0).unwrap();
        drop(budgets.ingress(control, &connection).await.unwrap());
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("stalled storage lost a queued request"),
            () = std::future::ready(()) => {}
        }
        drop(held);
        let accepted = waiting.await.unwrap();
        assert_eq!(budgets.ingress_data.available(), remaining);
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(2));
        drop(accepted);
        assert_eq!(connection.available(), 1);
        assert_eq!(budgets.ingress_data.available(), limits.data_bytes);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_request_releases_control_and_retains_data_charge_until_cancelled_or_admitted() {
        let limits = RemoteTransferLimits {
            active_data_operations: 1,
            active_control_operations: 1,
            ..RemoteTransferLimits::default()
        };
        let budgets = Budgets::new(limits);
        let connection = Arc::new(Capacity::new(1));
        let data = Header::new(Kind::Read, 1, binary::MAX_IO_CONTROL_BYTES, 0, 16).unwrap();
        let control = Header::new(Kind::Control, 0, 128, 0, 0).unwrap();
        for cancel in [true, false] {
            let held = budgets.operation_slot(false).await.unwrap();
            let parsed = budgets.ingress(control, &connection).await.unwrap();
            let mut waiting = Box::pin(budgets.request_operation(parsed, &connection));
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("admitted while saturated"),
                () = std::future::ready(()) => {}
            }
            assert_eq!(budgets.control_operations.available_permits(), 1);
            assert_eq!(budgets.ingress_control.available(), limits.control_bytes);
            assert_eq!(
                budgets.ingress_data.available(),
                limits.data_bytes - ingress_json_charge(128)
            );
            let start = tokio::time::Instant::now();
            assert!(budgets.ingress(data, &connection).await.is_err());
            let renewal = budgets.ingress(control, &connection).await.unwrap();
            assert_eq!(start.elapsed(), std::time::Duration::ZERO);
            drop(renewal);
            if cancel {
                drop(waiting);
                drop(held);
            } else {
                drop(held);
                let admitted = waiting.await.unwrap();
                assert_eq!(budgets.data_operations.available_permits(), 0);
                drop(admitted);
            }
            assert_eq!(budgets.ingress_data.available(), limits.data_bytes);
            assert_eq!(budgets.data_operations.available_permits(), 1);
            assert_eq!(connection.available(), 1);
        }
    }
    #[tokio::test]
    async fn hello_reservations_fit_all_default_control_slots() {
        let response = Message::ServerHello {
            version: mount_rs_remote_protocol::PROTOCOL_VERSION,
            session_id: "a".repeat(32),
        };
        let reservation = ResponseReservation::message(&response);
        let limits = RemoteTransferLimits::default();
        assert!(reservation.charge * limits.active_control_operations <= limits.control_bytes);
        let mut buffer = ResponseBuffer::new(reservation.wire_limit);
        binary::write_control(&mut buffer, &response).await.unwrap();
    }
    #[tokio::test]
    async fn forged_oversized_header_never_acquires_a_charge() {
        let budgets = Budgets::new(RemoteTransferLimits::default());
        let before = budgets.ingress_data.available();
        let header = Header {
            kind: Kind::Write,
            request_id: 1,
            control_len: 128,
            payload_len: binary::MAX_IO_BYTES + 1,
            count: 0,
        };
        assert!(matches!(
            budgets.ingress(header, &Arc::new(Capacity::new(1))).await,
            Err(FrameError::InvalidLength)
        ));
        assert_eq!(budgets.ingress_data.available(), before);
    }
    #[test]
    fn a_thousand_small_file_requests_fit_with_decoded_input_charged() {
        let limits = RemoteTransferLimits::default();
        let wire = 512 + mount_rs_remote_protocol::inline::MAX_BYTES.div_ceil(3) * 4;
        let charge = ingress_json_charge(wire);
        assert!(charge * 1000 <= limits.data_bytes);
        assert!(charge * limits.active_control_operations <= limits.control_bytes);
        for size in [
            1,
            wire,
            SMALL_CONTROL_BYTES,
            SMALL_CONTROL_BYTES + 1,
            binary::MAX_CONTROL_BYTES,
        ] {
            let charged = ingress_json_charge(size);
            assert!(charged >= size * JSON_EXPANSION + size.min(binary::MAX_IO_BYTES));
            assert!(charged <= json_charge(size));
        }
        // A full prefix plus JSON metadata and header fit the response
        // reservation made before opening the handle.
        assert!(wire < SMALL_CONTROL_BYTES);
    }

    #[test]
    fn worker_replies_fit_parallel_writes_and_full_block_reads() {
        use mount_rs_remote_protocol::{
            Operation,
            worker::{MAX_BATCH, MAX_BLOCK_BYTES, PART_BYTES},
        };
        let limits = RemoteTransferLimits::default();
        let reservation = |op: &str| {
            ResponseReservation::message(&Message::Request {
                request_id: 1,
                drive_id: "worker".into(),
                operation: Operation {
                    name: OperationName::BranchWorker,
                    body: serde_json::json!({"op": op}),
                },
            })
        };
        let stored = reservation("put");
        assert!(stored.wire_limit > MAX_BATCH * 68 + 1024);
        assert!(stored.charge * limits.active_data_operations <= limits.data_bytes);
        let block = reservation("get");
        assert!(block.wire_limit > MAX_BLOCK_BYTES.div_ceil(3) * 4 + 1024);
        assert!(block.charge * 16 <= limits.data_bytes);
        let snapshot = reservation("load");
        assert!(snapshot.wire_limit > PART_BYTES.div_ceil(3) * 4 + 1024);
        for op in ["continue", "load_paged", "continue_paged"] {
            let part = reservation(op);
            assert_eq!(snapshot.wire_limit, part.wire_limit);
            assert_eq!(snapshot.charge, part.charge);
        }
    }

    #[test]
    fn default_accepts_largest_generic_frame_charge() {
        assert!(
            json_charge(mount_rs_remote_protocol::MAX_FRAME_BYTES)
                <= RemoteTransferLimits::default().data_bytes
        );
        assert!(RemoteTransferLimits::default().validate().is_ok());
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;
    #[kani::proof]
    fn generic_control_charge_cannot_wrap_or_exceed_default_admission() {
        let length: usize = kani::any();
        kani::assume(length <= binary::MAX_CONTROL_BYTES);
        let charge = json_charge(length);
        assert!(ingress_json_charge(length) <= charge);
        assert!(
            ingress_json_charge(length)
                >= length * JSON_EXPANSION + length.min(binary::MAX_IO_BYTES)
        );
        assert!(charge >= length);
        assert!(charge <= 1024 * 1024 * 1024);
        assert_eq!(
            charge,
            length * JSON_EXPANSION + binary::MAX_IO_BYTES + binary::HEADER_BYTES
        );
        kani::cover!(length == binary::MAX_CONTROL_BYTES);
    }
}
