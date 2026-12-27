//! ONC RPC v2 (RFC 5531) and TCP record marking (RFC 5531 §11).

use crate::xdr::{XdrError, XdrReader, XdrWriter};

pub const RPC_VERSION: u32 = 2;
pub const RPC_CALL: u32 = 0;
pub const RPC_REPLY: u32 = 1;
pub const MSG_ACCEPTED: u32 = 0;
pub const MSG_DENIED: u32 = 1;
pub const RPC_SUCCESS: u32 = 0;
pub const RPC_PROG_UNAVAIL: u32 = 1;
pub const RPC_PROG_MISMATCH: u32 = 2;
pub const RPC_PROC_UNAVAIL: u32 = 3;
pub const RPC_GARBAGE_ARGS: u32 = 4;
pub const RPC_SYSTEM_ERR: u32 = 5;
pub const RPC_MISMATCH: u32 = 0;
pub const RPC_AUTH_ERROR: u32 = 1;
pub const AUTH_OK: u32 = 0;
pub const AUTH_BADCRED: u32 = 1;
pub const AUTH_REJECTEDCRED: u32 = 2;
pub const AUTH_BADVERF: u32 = 3;
pub const AUTH_REJECTEDVERF: u32 = 4;
pub const AUTH_TOOWEAK: u32 = 5;
pub const AUTH_INVALIDRESP: u32 = 6;
pub const AUTH_FAILED: u32 = 7;
pub const AUTH_NONE: u32 = 0;
pub const AUTH_SYS: u32 = 1;
pub const AUTH_SHORT: u32 = 2;
pub const RPC_MAX_AUTH_BYTES: usize = 400;
pub const RM_LAST_FRAGMENT: u32 = 0x8000_0000;
pub const RM_LENGTH_MASK: u32 = 0x7fff_ffff;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpaqueAuth {
    pub flavor: u32,
    pub body: Vec<u8>,
}

pub fn auth_null() -> OpaqueAuth {
    OpaqueAuth {
        flavor: AUTH_NONE,
        body: Vec::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthSysParams {
    pub stamp: u32,
    pub machine_name: String,
    pub uid: u32,
    pub gid: u32,
    pub gids: Vec<u32>,
}

pub fn encode_auth_sys(params: &AuthSysParams) -> Vec<u8> {
    crate::xdr::encode_xdr(|writer| {
        writer.u32(params.stamp);
        writer.string(&params.machine_name);
        writer.u32(params.uid);
        writer.u32(params.gid);
        let gids = &params.gids[..params.gids.len().min(16)];
        writer.array(gids, |writer, gid| writer.u32(*gid));
    })
}

pub fn decode_auth_sys(body: &[u8]) -> Result<AuthSysParams, XdrError> {
    let mut reader = XdrReader::new(body);
    let result = AuthSysParams {
        stamp: reader.u32("authsys stamp")?,
        machine_name: reader.string(255, "authsys machinename")?,
        uid: reader.u32("authsys uid")?,
        gid: reader.u32("authsys gid")?,
        gids: reader.array(16, "authsys gids", |reader| reader.u32("gid"))?,
    };
    reader.end("authsys body")?;
    Ok(result)
}

pub fn auth_sys(uid: u32, gid: u32, machine_name: impl Into<String>) -> OpaqueAuth {
    OpaqueAuth {
        flavor: AUTH_SYS,
        body: encode_auth_sys(&AuthSysParams {
            stamp: 0,
            machine_name: machine_name.into(),
            uid,
            gid,
            gids: Vec::new(),
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcCredentials {
    pub flavor: u32,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub gids: Vec<u32>,
}

pub fn credentials_of(credential: &OpaqueAuth) -> RpcCredentials {
    if credential.flavor != AUTH_SYS {
        return RpcCredentials {
            flavor: credential.flavor,
            uid: None,
            gid: None,
            gids: Vec::new(),
        };
    }
    match decode_auth_sys(&credential.body) {
        Ok(auth) => RpcCredentials {
            flavor: credential.flavor,
            uid: Some(auth.uid),
            gid: Some(auth.gid),
            gids: auth.gids,
        },
        Err(_) => RpcCredentials {
            flavor: credential.flavor,
            uid: None,
            gid: None,
            gids: Vec::new(),
        },
    }
}

/// Validate a call credential before any protocol dispatch. The public
/// `credentials_of` helper is intentionally lossy for codec inspection; a
/// server must not turn a malformed AUTH_SYS body into an anonymous or root
/// identity by using that helper alone.
pub(crate) fn checked_credentials_of(credential: &OpaqueAuth) -> Result<RpcCredentials, u32> {
    match credential.flavor {
        // RFC 5531 recommends an empty AUTH_NONE body but leaves its bytes
        // undefined, so a nonempty body is not itself a bad credential.
        AUTH_NONE => Ok(credentials_of(credential)),
        AUTH_SYS => {
            let auth = decode_auth_sys(&credential.body).map_err(|_| AUTH_BADCRED)?;
            Ok(RpcCredentials {
                flavor: AUTH_SYS,
                uid: Some(auth.uid),
                gid: Some(auth.gid),
                gids: auth.gids,
            })
        }
        _ => Err(AUTH_TOOWEAK),
    }
}

fn read_auth(
    reader: &mut XdrReader<'_>,
    flavor_label: &'static str,
    body_label: &'static str,
) -> Result<OpaqueAuth, XdrError> {
    Ok(OpaqueAuth {
        flavor: reader.u32(flavor_label)?,
        body: reader.var_opaque(RPC_MAX_AUTH_BYTES, body_label)?,
    })
}

fn write_auth(writer: &mut XdrWriter, auth: &OpaqueAuth) {
    writer.u32(auth.flavor);
    writer.var_opaque(&auth.body);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcCall {
    pub xid: u32,
    pub rpc_version: u32,
    pub program: u32,
    pub version: u32,
    pub procedure: u32,
    pub cred: OpaqueAuth,
    pub verifier: OpaqueAuth,
}

pub fn decode_call(bytes: &[u8]) -> Result<(RpcCall, XdrReader<'_>), XdrError> {
    let mut reader = XdrReader::new(bytes);
    let xid = reader.u32("xid")?;
    let message_type = reader.u32("mtype")?;
    if message_type != RPC_CALL {
        return Err(XdrError::new(
            format!("expected an RPC call, got mtype {message_type}"),
            4,
        ));
    }
    let call = RpcCall {
        xid,
        rpc_version: reader.u32("rpcvers")?,
        program: reader.u32("prog")?,
        version: reader.u32("vers")?,
        procedure: reader.u32("proc")?,
        cred: read_auth(&mut reader, "cred flavor", "cred body")?,
        verifier: read_auth(&mut reader, "verf flavor", "verf body")?,
    };
    Ok((call, reader))
}

pub fn encode_call(
    xid: u32,
    program: u32,
    version: u32,
    procedure: u32,
    cred: Option<&OpaqueAuth>,
    verifier: Option<&OpaqueAuth>,
    args: &[u8],
) -> Vec<u8> {
    let null = auth_null();
    let mut writer = XdrWriter::with_capacity(128 + args.len());
    writer.u32(xid);
    writer.u32(RPC_CALL);
    writer.u32(RPC_VERSION);
    writer.u32(program);
    writer.u32(version);
    writer.u32(procedure);
    write_auth(&mut writer, cred.unwrap_or(&null));
    write_auth(&mut writer, verifier.unwrap_or(&null));
    writer.raw(args);
    writer.into_bytes()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcReply {
    pub xid: u32,
    pub reply_stat: u32,
    pub accept_stat: Option<u32>,
    pub reject_stat: Option<u32>,
    pub auth_stat: Option<u32>,
    pub low: Option<u32>,
    pub high: Option<u32>,
    pub verifier: Option<OpaqueAuth>,
}

pub fn decode_reply(bytes: &[u8]) -> Result<(RpcReply, XdrReader<'_>), XdrError> {
    let mut reader = XdrReader::new(bytes);
    let xid = reader.u32("xid")?;
    let message_type = reader.u32("mtype")?;
    if message_type != RPC_REPLY {
        return Err(XdrError::new(
            format!("expected an RPC reply, got mtype {message_type}"),
            4,
        ));
    }
    let reply_stat = reader.u32("reply_stat")?;
    let mut reply = RpcReply {
        xid,
        reply_stat,
        accept_stat: None,
        reject_stat: None,
        auth_stat: None,
        low: None,
        high: None,
        verifier: None,
    };
    match reply_stat {
        MSG_ACCEPTED => {
            reply.verifier = Some(read_auth(
                &mut reader,
                "reply verf flavor",
                "reply verf body",
            )?);
            let accept_stat = reader.u32("accept_stat")?;
            reply.accept_stat = Some(accept_stat);
            if accept_stat == RPC_PROG_MISMATCH {
                reply.low = Some(reader.u32("mismatch low")?);
                reply.high = Some(reader.u32("mismatch high")?);
            }
        }
        MSG_DENIED => {
            let reject_stat = reader.u32("reject_stat")?;
            reply.reject_stat = Some(reject_stat);
            match reject_stat {
                RPC_MISMATCH => {
                    reply.low = Some(reader.u32("mismatch low")?);
                    reply.high = Some(reader.u32("mismatch high")?);
                }
                RPC_AUTH_ERROR => reply.auth_stat = Some(reader.u32("auth_stat")?),
                _ => return Err(XdrError::new("unknown reject_stat", reader.offset())),
            }
        }
        _ => return Err(XdrError::new("unknown reply_stat", reader.offset())),
    }
    Ok((reply, reader))
}

pub const ACCEPTED_REPLY_HEADER_SIZE: usize = 24;

/// A successful RPC reply always has an empty verifier.
pub(crate) fn accepted_header(xid: u32) -> [[u8; 4]; ACCEPTED_REPLY_HEADER_SIZE / 4] {
    [xid, RPC_REPLY, MSG_ACCEPTED, AUTH_NONE, 0, RPC_SUCCESS].map(u32::to_be_bytes)
}

pub fn write_accepted_reply_header(writer: &mut XdrWriter, xid: u32) {
    writer.raw(accepted_header(xid).as_flattened());
}

pub fn encode_accepted_reply(xid: u32, results: &[u8]) -> Vec<u8> {
    let mut writer = XdrWriter::with_capacity(ACCEPTED_REPLY_HEADER_SIZE + results.len());
    write_accepted_reply_header(&mut writer, xid);
    writer.raw(results);
    writer.into_bytes()
}

pub fn encode_accept_error(xid: u32, status: u32, mismatch: Option<(u32, u32)>) -> Vec<u8> {
    let mut writer = XdrWriter::with_capacity(48);
    let null = auth_null();
    writer.u32(xid);
    writer.u32(RPC_REPLY);
    writer.u32(MSG_ACCEPTED);
    write_auth(&mut writer, &null);
    writer.u32(status);
    if let Some((low, high)) = mismatch {
        writer.u32(low);
        writer.u32(high);
    }
    writer.into_bytes()
}

pub fn encode_auth_error(xid: u32, status: u32) -> Vec<u8> {
    let mut writer = XdrWriter::with_capacity(32);
    writer.u32(xid);
    writer.u32(RPC_REPLY);
    writer.u32(MSG_DENIED);
    writer.u32(RPC_AUTH_ERROR);
    writer.u32(status);
    writer.into_bytes()
}

pub fn encode_rpc_mismatch(xid: u32, low: u32, high: u32) -> Vec<u8> {
    let mut writer = XdrWriter::with_capacity(32);
    writer.u32(xid);
    writer.u32(RPC_REPLY);
    writer.u32(MSG_DENIED);
    writer.u32(RPC_MISMATCH);
    writer.u32(low);
    writer.u32(high);
    writer.into_bytes()
}

#[inline]
pub fn record_mark(length: usize) -> Result<[u8; 4], XdrError> {
    if length > RM_LENGTH_MASK as usize {
        return Err(XdrError::new("RPC fragment is too large", 0));
    }
    Ok((RM_LAST_FRAGMENT | length as u32).to_be_bytes())
}

pub fn frame_record(message: &[u8]) -> Result<Vec<u8>, XdrError> {
    let mark = record_mark(message.len())?;
    let mut framed = Vec::with_capacity(4 + message.len());
    framed.extend_from_slice(&mark);
    framed.extend_from_slice(message);
    Ok(framed)
}

pub fn frame_fragments(message: &[u8], size: usize) -> Result<Vec<u8>, XdrError> {
    if size == 0 {
        return Err(XdrError::new("fragment size must be positive", 0));
    }
    let mut result = Vec::new();
    if message.is_empty() {
        result.extend_from_slice(&record_mark(0)?);
        return Ok(result);
    }
    let mut at = 0;
    while at < message.len() {
        let end = (at + size).min(message.len());
        let last = end == message.len();
        let mark = (if last { RM_LAST_FRAGMENT } else { 0 } | (end - at) as u32).to_be_bytes();
        result.extend_from_slice(&mark);
        result.extend_from_slice(&message[at..end]);
        at = end;
    }
    Ok(result)
}

pub const DEFAULT_RECORD_LIMIT: usize = 8 * 1024 * 1024;

fn checked_record_assembled(assembled: usize, fragment: usize, limit: usize) -> Option<usize> {
    assembled
        .checked_add(fragment)
        .filter(|total| *total <= limit)
}

fn record_pending_fits(buffered: usize, assembled: usize, fragments: usize, limit: usize) -> bool {
    // Each completed fragment carries a four-byte record mark. Subtract from
    // the budget before comparing, so even the public usize::MAX limit stays
    // non-panicking and never hides a wrapped counter.
    let budget = limit as u128 + 4;
    let marks = fragments as u128 * 4;
    if marks > budget {
        return false;
    }
    let budget = budget - marks;
    if buffered as u128 > budget {
        return false;
    }
    assembled as u128 <= budget - buffered as u128
}

/// Reassembles TCP record-marking fragments. Records returned by `push` own their bytes.
#[derive(Debug, Clone)]
pub struct RecordAssembler {
    buffer: Vec<u8>,
    fragments: Vec<Vec<u8>>,
    assembled: usize,
    fragment_count: usize,
    limit: usize,
    max_fragments: usize,
}

// A worker can outlive the read that supplied its call. Keep ordinary
// metadata and READ requests in its future without pinning a socket buffer.
const INLINE_CALL_BYTES: usize = 96;
// A larger split call may need one allocation. Keep the entire local
// dispatch window eligible without enlarging every worker's inline record.
const SPLIT_CALL_BYTES: usize = 512;

pub(crate) enum CallRecord<'a> {
    // A complete, validated frame in the current socket read.
    Borrowed(&'a [u8]),
    Inline {
        bytes: [u8; INLINE_CALL_BYTES],
        len: u8,
    },
    Owned(Vec<u8>),
}

impl CallRecord<'_> {
    // A cache hit can use the input buffer in place. A spawned worker may
    // outlive the next read, so detach its call before handing it off.
    pub(crate) fn into_worker(self) -> CallRecord<'static> {
        match self {
            Self::Borrowed(call) if call.len() <= INLINE_CALL_BYTES => {
                let mut bytes = [0; INLINE_CALL_BYTES];
                bytes[..call.len()].copy_from_slice(call);
                CallRecord::Inline {
                    bytes,
                    len: call.len() as u8,
                }
            }
            Self::Borrowed(call) => CallRecord::Owned(call.to_vec()),
            Self::Inline { bytes, len } => CallRecord::Inline { bytes, len },
            Self::Owned(bytes) => CallRecord::Owned(bytes),
        }
    }
}

impl std::ops::Deref for CallRecord<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Borrowed(call) => call,
            Self::Inline { bytes, len } => &bytes[..usize::from(*len)],
            Self::Owned(bytes) => bytes,
        }
    }
}

pub(crate) enum IncomingCalls<'a> {
    Complete {
        first: Option<CallRecord<'a>>,
        remaining: &'a [u8],
    },
    Reassembled(std::vec::IntoIter<Vec<u8>>),
}

impl IncomingCalls<'_> {
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Complete { first, remaining } => first.is_none() && remaining.is_empty(),
            Self::Reassembled(calls) => calls.len() == 0,
        }
    }
}

impl<'a> Iterator for IncomingCalls<'a> {
    type Item = CallRecord<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let remaining = match self {
            Self::Reassembled(calls) => return calls.next().map(CallRecord::Owned),
            Self::Complete { first, remaining } => {
                if let Some(call) = first.take() {
                    return Some(call);
                }
                remaining
            }
        };
        // Every mark and length was checked before exposing the first call.
        let input = *remaining;
        let (mark, payload) = input.split_first_chunk::<4>()?;
        let length = (u32::from_be_bytes(*mark) & RM_LENGTH_MASK) as usize;
        let (call, tail) = payload.split_at(length);
        *remaining = tail;
        Some(CallRecord::Borrowed(call))
    }
}

impl Default for RecordAssembler {
    fn default() -> Self {
        Self::new(DEFAULT_RECORD_LIMIT)
    }
}

impl RecordAssembler {
    pub fn new(limit: usize) -> Self {
        Self {
            buffer: Vec::new(),
            fragments: Vec::new(),
            assembled: 0,
            fragment_count: 0,
            limit,
            max_fragments: (limit / 1024).max(64),
        }
    }

    pub fn pending(&self) -> usize {
        self.buffer
            .len()
            .saturating_add(self.assembled)
            .saturating_add(self.fragment_count.saturating_mul(4))
    }

    // A marker split across reads can go through the general decoder.
    // Only optimize the start of a record with one complete marker.
    fn single_length(&self, chunk: &[u8]) -> Option<usize> {
        if self.fragment_count != 0 || self.assembled != 0 {
            return None;
        }
        let prefix = if self.buffer.is_empty() {
            chunk
        } else {
            self.buffer.as_slice()
        };
        self.call_length(*prefix.first_chunk()?)
    }

    // Validate a complete read before exposing any call. A non-final
    // fragment or an error replays the original input through push().
    #[inline]
    pub(crate) fn incoming<'a>(&mut self, chunk: &'a [u8]) -> Result<IncomingCalls<'a>, XdrError> {
        if self.fragment_count == 0 && self.assembled == 0 {
            if self.buffer.is_empty() {
                if let Some((remaining, tail)) = self.validated_calls(chunk) {
                    if !tail.is_empty() {
                        self.buffer.extend_from_slice(tail);
                    }
                    return Ok(IncomingCalls::Complete {
                        first: None,
                        remaining,
                    });
                }
            } else if let Some(calls) = self.split_calls(chunk) {
                return Ok(calls);
            }
        }
        self.push(chunk)
            .map(|calls| IncomingCalls::Reassembled(calls.into_iter()))
    }

    // Keep the optional first record and its copies out of the common
    // complete-read path. Reconstruct only the first split call here.
    #[inline(never)]
    fn split_calls<'a>(&mut self, chunk: &'a [u8]) -> Option<IncomingCalls<'a>> {
        // The marker is four bytes. Match the cached prefix and the read
        // directly, including when the whole marker was already buffered.
        let (marker, cached, payload) = match (self.buffer.as_slice(), chunk) {
            ([a, b, c, d, cached @ ..], payload) => ([*a, *b, *c, *d], cached, payload),
            ([a], [b, c, d, payload @ ..])
            | ([a, b], [c, d, payload @ ..])
            | ([a, b, c], [d, payload @ ..]) => ([*a, *b, *c, *d], &[][..], payload),
            _ => return None,
        };
        let size = self.call_length(marker)?;
        if size > SPLIT_CALL_BYTES {
            return None;
        }
        let (suffix, rest) = payload.split_at_checked(size.checked_sub(cached.len())?)?;
        let (remaining, tail) = self.validated_calls(rest)?;
        let first = if size <= INLINE_CALL_BYTES {
            let mut bytes = [0; INLINE_CALL_BYTES];
            bytes[..cached.len()].copy_from_slice(cached);
            bytes[cached.len()..size].copy_from_slice(suffix);
            CallRecord::Inline {
                bytes,
                len: size as u8,
            }
        } else if cached.is_empty() {
            CallRecord::Borrowed(suffix)
        } else {
            let mut bytes = Vec::with_capacity(size);
            bytes.extend_from_slice(cached);
            bytes.extend_from_slice(suffix);
            CallRecord::Owned(bytes)
        };
        self.buffer.clear();
        if !tail.is_empty() {
            self.buffer.extend_from_slice(tail);
        }
        Some(IncomingCalls::Complete {
            first: Some(first),
            remaining,
        })
    }

    // Inspect all complete marks before publishing records or changing the
    // saved prefix. A fragment or invalid length falls back to push().
    #[inline]
    fn validated_calls<'a>(&self, chunk: &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
        let mut tail = chunk;
        while let Some((&marker, payload)) = tail.split_first_chunk::<4>() {
            let size = self.call_length(marker)?;
            let Some(rest) = payload.get(size..) else {
                break;
            };
            tail = rest;
        }
        let remaining = &chunk[..chunk.len() - tail.len()];
        Some((remaining, tail))
    }

    fn call_length(&self, marker: [u8; 4]) -> Option<usize> {
        let mark = u32::from_be_bytes(marker);
        let length = (mark & RM_LENGTH_MASK) as usize;
        (mark & RM_LAST_FRAGMENT != 0 && length <= self.limit).then_some(length)
    }

    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, XdrError> {
        if let Some(length) = self.single_length(chunk) {
            if self.buffer.is_empty() && chunk.len() == length + 4 {
                return Ok(vec![chunk[4..].to_vec()]);
            }
            // A payload exactly filling one or more reads can leave
            // four bytes for the next read and double a large buffer
            // for that tail. Reserve its final size only when growth
            // is necessary and at least half its size has arrived.
            let received = self.buffer.len().saturating_add(chunk.len());
            if length > 64 * 1024
                && received > self.buffer.capacity()
                && received <= length + 4
                && received >= length.div_ceil(2)
            {
                self.buffer.reserve_exact(length + 4 - self.buffer.len());
            }
        }
        self.buffer.extend_from_slice(chunk);
        let mut records = Vec::new();
        let mut consumed = 0;
        loop {
            if self.buffer.len().saturating_sub(consumed) < 4 {
                break;
            }
            let mark = u32::from_be_bytes(
                self.buffer[consumed..consumed + 4]
                    .try_into()
                    .expect("record mark is four bytes"),
            );
            let length = (mark & RM_LENGTH_MASK) as usize;
            let Some(next_assembled) = checked_record_assembled(self.assembled, length, self.limit)
            else {
                return Err(XdrError::new(
                    format!("RPC record exceeds {} bytes", self.limit),
                    consumed,
                ));
            };
            if self.fragment_count >= self.max_fragments {
                return Err(XdrError::new(
                    format!("RPC record exceeds {} fragments", self.max_fragments),
                    consumed,
                ));
            }
            if self.buffer.len().saturating_sub(consumed) < 4 + length {
                break;
            }
            if mark & RM_LAST_FRAGMENT != 0 && self.fragment_count == 0 {
                // The usual single-fragment call already has its final
                // length. No need to allocate and join a fragment list.
                let start = consumed + 4;
                consumed = start + length;
                if consumed == self.buffer.len()
                    && length > 64 * 1024
                    && self.buffer.capacity() <= length.saturating_mul(2)
                {
                    // A large final record already owns a suitable
                    // allocation. Move it out instead of copying it.
                    self.buffer.drain(..start);
                    records.push(std::mem::take(&mut self.buffer));
                    consumed = 0;
                    break;
                }
                records.push(self.buffer[start..consumed].to_vec());
                continue;
            }
            consumed += 4;
            if length != 0 {
                self.fragments
                    .push(self.buffer[consumed..consumed + length].to_vec());
                consumed += length;
            }
            self.assembled = next_assembled;
            self.fragment_count += 1;
            if mark & RM_LAST_FRAGMENT != 0 {
                let mut record = Vec::with_capacity(self.assembled);
                for fragment in self.fragments.drain(..) {
                    record.extend_from_slice(&fragment);
                }
                records.push(record);
                self.assembled = 0;
                self.fragment_count = 0;
            }
        }
        if consumed > 0 {
            // A large call can span many socket reads. Once consumed, do
            // not keep a record-sized allocation for the connection's
            // lifetime. Preserve any prefix of the following RPC.
            const KEEP: usize = 64 * 1024;
            if self.buffer.capacity() > KEEP && self.buffer.len() - consumed <= KEEP {
                self.buffer = self.buffer[consumed..].to_vec();
            } else {
                self.buffer.drain(..consumed);
            }
        }
        if !record_pending_fits(
            self.buffer.len(),
            self.assembled,
            self.fragment_count,
            self.limit,
        ) {
            return Err(XdrError::new("RPC record buffer exceeds limit", 0));
        }
        Ok(records)
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    /// Every usize counter and configured limit is symbolic. This is the
    /// production decision used before accepting a new TCP fragment; it does
    /// not model fragment buffering or a peer's socket schedule.
    #[kani::proof]
    #[kani::unwind(2)]
    fn record_fragment_total_never_wraps_or_exceeds_limit() {
        let assembled: usize = kani::any();
        let fragment: usize = kani::any();
        let limit: usize = kani::any();
        let result = checked_record_assembled(assembled, fragment, limit);
        let exact = assembled as u128 + fragment as u128;
        let admitted = exact <= limit as u128 && exact <= usize::MAX as u128;
        assert_eq!(result.is_some(), admitted);
        if let Some(total) = result {
            assert_eq!(total as u128, exact);
            assert!(total <= limit);
        }
        kani::cover!(assembled == 3 && fragment == 2 && limit == 5 && result == Some(5));
        kani::cover!(assembled == 3 && fragment == 2 && limit == 4 && result.is_none());
        kani::cover!(assembled == usize::MAX && fragment == 1 && result.is_none());
        kani::cover!(assembled == limit && fragment == 0 && result == Some(limit));
    }

    /// Buffered payload, accumulated fragment data, and four-byte marks must
    /// fit the exact record envelope. The oracle sums in u128 independently
    /// of the production helper's subtraction-based budget check.
    #[kani::proof]
    #[kani::unwind(2)]
    fn record_pending_budget_matches_exact_wire_envelope() {
        let buffered: usize = kani::any();
        let assembled: usize = kani::any();
        let fragments: usize = kani::any();
        let limit: usize = kani::any();
        let fits = record_pending_fits(buffered, assembled, fragments, limit);
        let exact = buffered as u128 + assembled as u128 + (fragments as u128 * 4);
        let envelope = limit as u128 + 4;
        assert_eq!(fits, exact <= envelope);
        kani::cover!(limit == 0 && buffered == 4 && assembled == 0 && fragments == 0 && fits);
        kani::cover!(limit == 0 && buffered == 5 && assembled == 0 && fragments == 0 && !fits);
        kani::cover!(limit == 0 && buffered == 0 && assembled == 0 && fragments == 1 && fits);
        kani::cover!(
            limit == usize::MAX && buffered == 0 && assembled == 0 && fragments == 0 && fits
        );
        kani::cover!(limit == 0 && fragments == usize::MAX && !fits);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_split_calls_stay_inline_even_when_both_ends_are_partial() {
        let values: [&[u8]; 4] = [&[], b"abc", &[7; INLINE_CALL_BYTES], b"payload"];
        let stream = values
            .iter()
            .cycle()
            .take(24)
            .flat_map(|v| frame_record(v).unwrap())
            .collect::<Vec<_>>();
        for width in 1..=stream.len() {
            let mut assembler = RecordAssembler::new(INLINE_CALL_BYTES);
            let mut reference = assembler.clone();
            for chunk in stream.chunks(width) {
                let expected = reference.push(chunk).unwrap();
                let mut calls = assembler.incoming(chunk).unwrap();
                assert_eq!(calls.is_empty(), expected.is_empty());
                for v in expected {
                    let call = calls.next().unwrap().into_worker();
                    assert!(matches!(call, CallRecord::Inline { .. }), "width {width}");
                    assert_eq!(&*call, v, "width {width}");
                }
                assert!(calls.is_empty());
                assert!(calls.next().is_none());
                assert_eq!(assembler.pending(), reference.pending());
            }
            assert_eq!(assembler.pending(), 0);
        }
    }

    #[test]
    fn bad_marker_after_split_preserves_the_original_error_and_state() {
        let mut input = frame_record(b"first").unwrap();
        input.extend_from_slice(&frame_record(b"next").unwrap());
        input.extend_from_slice(&record_mark(6).unwrap());
        for cut in 0..input.len() {
            let mut assembler = RecordAssembler::new(5);
            let mut original = assembler.clone();
            assert_eq!(
                assembler.incoming(&input[..cut]).unwrap().count(),
                original.push(&input[..cut]).unwrap().len()
            );
            let actual = assembler.incoming(&input[cut..]).err().unwrap();
            let expected = original.push(&input[cut..]).unwrap_err();
            assert_eq!(
                (actual.offset, actual.message),
                (expected.offset, expected.message)
            );
            assert_eq!(assembler.pending(), original.pending());
        }
    }

    #[test]
    fn incoming_calls_preserve_every_split_and_fragment() {
        let values = [
            vec![],
            vec![4; 64],
            vec![5; INLINE_CALL_BYTES],
            vec![6; INLINE_CALL_BYTES + 1],
        ];
        let mut stream = Vec::new();
        for value in &values {
            stream.extend_from_slice(&frame_record(value).unwrap());
        }
        let mut fast = RecordAssembler::new(INLINE_CALL_BYTES + 1);
        let mut records = fast.incoming(&stream).unwrap().map(CallRecord::into_worker);
        assert!(matches!(
            records.next(),
            Some(CallRecord::Inline { len: 0, .. })
        ));
        assert!(matches!(
            records.next(),
            Some(CallRecord::Inline { len: 64, .. })
        ));
        assert!(matches!(records.next(), Some(CallRecord::Inline { .. })));
        assert!(matches!(records.next(), Some(CallRecord::Owned(_))));
        assert!(records.next().is_none());
        // Include a non-final empty fragment and a split payload.
        stream.extend_from_slice(&0_u32.to_be_bytes());
        stream.extend_from_slice(&2_u32.to_be_bytes());
        stream.extend_from_slice(b"ab");
        stream.extend_from_slice(&frame_record(b"c").unwrap());
        for cut in 0..=stream.len() {
            let mut actual = RecordAssembler::new(INLINE_CALL_BYTES + 1);
            let mut reference = actual.clone();
            for input in [&stream[..cut], &stream[cut..]] {
                let got = actual
                    .incoming(input)
                    .unwrap()
                    .map(|call| call.to_vec())
                    .collect::<Vec<_>>();
                assert_eq!(got, reference.push(input).unwrap(), "cut {cut}");
                assert_eq!(actual.pending(), reference.pending(), "cut {cut}");
            }
            assert_eq!(actual.pending(), 0);
        }
    }

    #[test]
    fn complete_calls_borrow_until_worker_handoff() {
        let values = [
            vec![],
            vec![1; 64],
            vec![2; 76],
            vec![3; INLINE_CALL_BYTES],
            vec![4; INLINE_CALL_BYTES + 1],
            vec![5; 512],
        ];
        let mut input = values
            .iter()
            .flat_map(|value| frame_record(value).unwrap())
            .collect::<Vec<_>>();
        let mut assembler = RecordAssembler::new(512);
        let workers: Vec<CallRecord<'static>> = {
            let mut calls = assembler.incoming(&input).unwrap();
            let mut offset = 0;
            let mut workers = Vec::new();
            for value in &values {
                offset += 4;
                let call = calls.next().unwrap();
                assert!(matches!(call, CallRecord::Borrowed(_)));
                assert!(std::ptr::eq(&*call, &input[offset..offset + value.len()]));
                offset += value.len();
                let worker = call.into_worker();
                if value.len() <= INLINE_CALL_BYTES {
                    assert!(matches!(worker, CallRecord::Inline { .. }));
                } else {
                    assert!(matches!(worker, CallRecord::Owned(_)));
                }
                workers.push(worker);
            }
            assert!(calls.is_empty());
            assert_eq!(offset, input.len());
            workers
        };
        input.fill(0xff);
        for (worker, value) in workers.iter().zip(values) {
            assert_eq!(&**worker, value);
        }
    }

    #[test]
    fn split_call_keeps_its_storage_and_next_call_borrows() {
        let first = [7; INLINE_CALL_BYTES];
        let second = [8; INLINE_CALL_BYTES + 1];
        let mut input = frame_record(&first).unwrap();
        let end = input.len();
        input.extend_from_slice(&frame_record(&second).unwrap());
        for cut in 1..end {
            let mut assembler = RecordAssembler::new(second.len());
            assert!(assembler.incoming(&input[..cut]).unwrap().is_empty());
            let mut calls = assembler.incoming(&input[cut..]).unwrap();
            let partial = calls.next().unwrap();
            assert!(matches!(partial, CallRecord::Inline { .. }));
            assert_eq!(&*partial.into_worker(), &first);
            let complete = calls.next().unwrap();
            assert!(matches!(complete, CallRecord::Borrowed(_)));
            assert!(std::ptr::eq(&*complete, &input[end + 4..]));
            assert_eq!(&*complete, &second);
            assert!(calls.is_empty());
            assert_eq!(assembler.pending(), 0);
        }
    }

    #[test]
    fn wider_split_borrows_the_following_batch_and_keeps_the_tail() {
        for size in [INLINE_CALL_BYTES + 1, 128, SPLIT_CALL_BYTES] {
            let first = vec![5; size];
            let mut stream = frame_record(&first).unwrap();
            let end = stream.len();
            for n in [64, 76, 128] {
                stream.extend(frame_record(&vec![6; n]).unwrap());
            }
            let final_call = frame_record(b"xyz").unwrap();
            stream.extend_from_slice(&final_call[..5]);
            for cut in 1..end {
                let mut asm = RecordAssembler::new(SPLIT_CALL_BYTES);
                assert!(asm.incoming(&stream[..cut]).unwrap().is_empty());
                let mut calls = asm.incoming(&stream[cut..]).unwrap();
                let joined = calls.next().unwrap();
                if cut <= 4 {
                    assert!(matches!(joined, CallRecord::Borrowed(_)));
                    assert!(std::ptr::eq(&*joined, &stream[4..end]));
                } else {
                    assert!(matches!(joined, CallRecord::Owned(_)));
                }
                let worker = joined.into_worker();
                assert_eq!(&*worker, first.as_slice());
                let mut pos = end;
                for n in [64, 76, 128] {
                    let call = calls.next().unwrap();
                    assert!(matches!(call, CallRecord::Borrowed(_)));
                    pos += 4;
                    assert!(std::ptr::eq(&*call, &stream[pos..pos + n]));
                    pos += n;
                }
                assert!(calls.is_empty());
                assert_eq!(asm.pending(), 5);
                let tail = asm.incoming(&final_call[5..]).unwrap().next().unwrap();
                assert_eq!(&*tail, b"xyz");
                assert_eq!(asm.pending(), 0);
                assert_eq!(&*worker, first.as_slice());
            }
        }
    }

    #[test]
    fn wider_split_retains_fragment_and_bad_tail_semantics() {
        let first = frame_record(&[3; 128]).unwrap();
        for cut in [1, 4, 5, 119] {
            for bad in [false, true] {
                let mut rest = first[cut..].to_vec();
                rest.extend(frame_record(b"valid").unwrap());
                if bad {
                    rest.extend_from_slice(&record_mark(129).unwrap());
                } else {
                    rest.extend(frame_fragments(b"split", 2).unwrap());
                }
                let mut fast = RecordAssembler::new(128);
                let mut original = fast.clone();
                assert!(fast.incoming(&first[..cut]).unwrap().is_empty());
                assert!(original.push(&first[..cut]).unwrap().is_empty());
                let calls = fast
                    .incoming(&rest)
                    .map(|calls| calls.map(|c| c.to_vec()).collect::<Vec<_>>());
                assert_eq!(calls, original.push(&rest));
                assert_eq!(fast.pending(), original.pending());
            }
        }
    }

    #[test]
    fn split_boundaries_retain_bytes_across_three_reads_and_worker_handoff() {
        for size in [95, 96, 97, 511, 512, 513, 65_536, 65_537] {
            let first: Vec<u8> = (0..size).map(|i| i as u8).collect();
            let mut wire = frame_record(&first).unwrap();
            wire.extend(frame_record(&[7; 64]).unwrap());
            let tail = wire.len();
            wire.extend(frame_record(&[8; 128]).unwrap());
            for (a, b) in [(1, 4), (3, 5), (4, 4 + size / 2), (1, size + 3)] {
                let mut fast = RecordAssembler::new(size.max(128));
                let mut reference = fast.clone();
                let mut records = Vec::new();
                let mut start = 0;
                for end in [a, b, tail + 3, tail + 5, wire.len()] {
                    let part = &wire[start..end];
                    let expected = reference.push(part).unwrap();
                    let mut calls = fast.incoming(part).unwrap();
                    for value in expected {
                        let record = calls.next().unwrap();
                        assert_eq!(&*record, &value, "size {size}, cuts {a},{b}");
                        if records.is_empty() {
                            match size {
                                0..=96 => assert!(matches!(&record, CallRecord::Inline { .. })),
                                97..=512 if b == 4 => {
                                    assert!(matches!(&record, CallRecord::Borrowed(_)))
                                }
                                _ => assert!(matches!(&record, CallRecord::Owned(_))),
                            }
                        }
                        records.push(record.into_worker());
                    }
                    assert!(calls.next().is_none());
                    assert_eq!(fast.pending(), reference.pending());
                    start = end;
                }
                assert_eq!(fast.pending(), 0);
                drop(fast);
                assert_eq!(records.len(), 3);
                assert_eq!(&*records[0], first.as_slice());
                assert_eq!(&*records[1], &[7; 64]);
                assert_eq!(&*records[2], &[8; 128]);
            }
        }
    }

    #[test]
    fn split_first_mark_still_honours_the_configured_limit() {
        for size in [96, 97, 128, 512, 513, 65_537] {
            let marker = record_mark(size).unwrap();
            for cut in 1..4 {
                let mut fast = RecordAssembler::new(size - 1);
                let mut reference = fast.clone();
                assert!(fast.incoming(&marker[..cut]).unwrap().is_empty());
                assert!(reference.push(&marker[..cut]).unwrap().is_empty());
                let expected = reference.push(&marker[cut..]).unwrap_err();
                let error = fast.incoming(&marker[cut..]).err().expect("over limit");
                assert_eq!(error, expected);
                assert_eq!(fast.pending(), reference.pending());
            }
        }
    }

    #[test]
    fn fragmented_call_reuses_assembled_bytes_on_worker_handoff() {
        let mut input = 2_u32.to_be_bytes().to_vec();
        input.extend_from_slice(b"ab");
        input.extend_from_slice(&frame_record(b"cd").unwrap());
        let mut assembler = RecordAssembler::new(4);
        let call = assembler.incoming(&input).unwrap().next().unwrap();
        assert!(matches!(call, CallRecord::Owned(_)));
        let original = call.as_ptr();
        let worker = call.into_worker();
        input.fill(0xff);
        assert!(matches!(worker, CallRecord::Owned(_)));
        assert_eq!(worker.as_ptr(), original);
        assert_eq!(&*worker, b"abcd");
    }

    #[test]
    fn incoming_rejects_a_bad_tail_before_dispatch() {
        let mut input = frame_record(b"ok").unwrap();
        input.extend_from_slice(&record_mark(4).unwrap());
        let mut assembler = RecordAssembler::new(3);
        let error = assembler.incoming(&input).err().expect("over limit");
        let original = RecordAssembler::new(3).push(&input).unwrap_err();
        assert_eq!(error.offset, original.offset);
        assert_eq!(error.message, original.message);
    }

    #[test]
    fn max_record_limit_accepts_an_empty_push_without_overflow() {
        let mut assembler = RecordAssembler::new(usize::MAX);
        assert!(assembler.push(&[]).unwrap().is_empty());
        assert_eq!(assembler.pending(), 0);
    }

    #[test]
    fn fragment_accumulator_rejects_overflow_even_at_max_limit() {
        let mut assembler = RecordAssembler::new(usize::MAX);
        assembler.assembled = usize::MAX;
        assert!(assembler.push(&[0x80, 0, 0, 1, 0xaa]).is_err());
    }

    #[test]
    fn pending_accounting_saturates_when_state_exceeds_usize() {
        let mut assembler = RecordAssembler::new(usize::MAX);
        assembler.assembled = usize::MAX;
        assembler.fragment_count = 1;
        assert_eq!(assembler.pending(), usize::MAX);
    }

    #[test]
    fn a_length_marker_does_not_preallocate_a_large_call() {
        let mut reader = RecordAssembler::default();
        let header = record_mark(DEFAULT_RECORD_LIMIT).unwrap();
        assert!(reader.push(&header).unwrap().is_empty());
        assert!(reader.push(&[0; 4096]).unwrap().is_empty());
        assert!(reader.buffer.capacity() <= 64 * 1024);
        assert_eq!(reader.pending(), 4100);
    }

    #[test]
    fn a_large_record_does_not_hold_its_buffer_for_the_next_call() {
        let large = vec![35; 128 * 1024 + 17];
        let frame = frame_record(&large).unwrap();
        let tail = frame_record(b"after").unwrap();
        for cut in 0..=tail.len() {
            let mut reader = RecordAssembler::new(large.len() + 1024);
            assert!(reader.push(&frame[..65536]).unwrap().is_empty());
            let rest = [&frame[65536..], &tail[..cut]].concat();
            let mut records = reader.push(&rest).unwrap();
            assert!(reader.buffer.capacity() <= 64 * 1024);
            assert_eq!(reader.pending(), if cut == tail.len() { 0 } else { cut });
            records.extend(reader.push(&tail[cut..]).unwrap());
            assert_eq!(records, [large.as_slice(), b"after".as_slice()]);
            assert_eq!(reader.pending(), 0);
        }
    }

    #[test]
    fn empty_fragments_and_whole_records_obey_the_same_limits() {
        let mut initial = frame_record(b"abc").unwrap();
        initial[0] &= 0x7f;
        let empty = frame_record(b"").unwrap();
        let tail = frame_record(b"def").unwrap();
        let wire = [empty.as_slice(), &initial, &tail, &empty, &tail].concat();
        for i in 0..=wire.len() {
            let mut decoder = RecordAssembler::new(16);
            let mut decoded = decoder.push(&wire[..i]).unwrap();
            decoded.extend(decoder.push(&wire[i..]).unwrap());
            assert_eq!(
                decoded,
                [
                    b"".as_slice(),
                    b"abcdef".as_slice(),
                    b"".as_slice(),
                    b"def".as_slice()
                ]
            );
            assert_eq!(decoder.pending(), 0);
        }
        assert!(RecordAssembler::new(2).push(&tail).is_err());
        let mut maxed = RecordAssembler::new(4096);
        let many = vec![0; 4 * maxed.max_fragments];
        assert!(maxed.push(&many).unwrap().is_empty());
        assert!(maxed.push(&tail).is_err());
        assert_eq!(
            RecordAssembler::new(0).push(&empty).unwrap(),
            [Vec::<u8>::new()]
        );
    }

    #[test]
    fn every_two_chunk_split_reassembles_one_last_fragment() {
        for payload in [0, 1, 0x80, 0xff] {
            let wire = [0x80, 0, 0, 1, payload];
            for split in 0..=wire.len() {
                let mut assembler = RecordAssembler::new(1);
                let mut records = assembler.push(&wire[..split]).unwrap();
                records.extend(assembler.push(&wire[split..]).unwrap());
                assert_eq!(
                    records,
                    vec![vec![payload]],
                    "payload {payload} split {split}"
                );
                assert_eq!(assembler.pending(), 0);
            }
        }
    }

    #[test]
    fn call_and_fragmented_record_round_trip() {
        let credential = auth_sys(1000, 1000, "test");
        let call = encode_call(7, 100_003, 3, 6, Some(&credential), None, &[1, 2, 3]);
        let framed = frame_fragments(&call, 5).unwrap();
        let mut assembler = RecordAssembler::new(1024);
        let mut records = Vec::new();
        for chunk in framed.chunks(3) {
            records.extend(assembler.push(chunk).unwrap());
        }
        assert_eq!(records, vec![call]);
        let (decoded, mut args) = decode_call(&records[0]).unwrap();
        assert_eq!(decoded.xid, 7);
        assert_eq!(decoded.program, 100_003);
        assert_eq!(credentials_of(&decoded.cred).uid, Some(1000));
        assert_eq!(args.rest(), vec![1, 2, 3]);
    }

    #[test]
    fn rpc_header_errors_keep_their_field_labels_and_offsets() {
        let call = encode_call(7, 100_003, 3, 0, None, None, &[]);
        for (end, label) in [
            (24, "cred flavor"),
            (28, "cred body length"),
            (32, "verf flavor"),
            (36, "verf body length"),
        ] {
            let err = decode_call(&call[..end]).err().expect("truncated call");
            assert_eq!(err.offset, end);
            assert_eq!(
                err.message,
                format!("truncated {label}: need 4 bytes, 0 left")
            );
        }
        let reply = encode_accepted_reply(7, &[]);
        for (end, label) in [(12, "reply verf flavor"), (16, "reply verf body length")] {
            let err = decode_reply(&reply[..end]).err().expect("truncated reply");
            assert_eq!(err.offset, end);
            assert_eq!(
                err.message,
                format!("truncated {label}: need 4 bytes, 0 left")
            );
        }
    }

    #[test]
    fn accepted_reply_has_rfc_header() {
        let reply = encode_accepted_reply(9, &[0xaa]);
        assert_eq!(&reply[..8], &[0, 0, 0, 9, 0, 0, 0, 1]);
        assert_eq!(reply.len(), ACCEPTED_REPLY_HEADER_SIZE + 1);
    }
}
