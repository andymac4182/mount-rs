use super::*;
use mount_rs_9p::{P9_GETATTR_BASIC, P9_QTDIR};
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use tokio::net::TcpSocket;
use tokio::task::JoinSet;
use tokio::time::{Instant, interval_at, sleep_until, timeout_at};

const GROUPS: usize = 64;
const PER_SECOND: usize = 200;
const MIN_RPS: usize = 10_000;
const WARMUP_SECONDS: usize = 2;

struct Client {
    stream: TcpStream,
    root: u64,
}

impl Client {
    fn bind(ports: &mut impl Iterator<Item = u16>) -> TcpSocket {
        // One loopback destination can exhaust macOS's automatic source port
        // range at 16,384 links. Bind only unused, unprivileged loopback ports.
        let socket = TcpSocket::new_v4().unwrap();
        for port in ports {
            match socket.bind((Ipv4Addr::LOCALHOST, port).into()) {
                Ok(()) => return socket,
                Err(e) if e.kind() == ErrorKind::AddrInUse => continue,
                Err(e) => panic!("cannot bind loopback client port {port}: {e}"),
            }
        }
        panic!("out of loopback client ports");
    }

    async fn connect(addr: SocketAddr, ports: &mut impl Iterator<Item = u16>) -> Self {
        let socket = Self::bind(ports);
        let mut stream = socket.connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        stream.write_all(&version_request(P9_NOTAG)).await.unwrap();
        let (header, version) =
            decode_message_as(&read_frame(&mut stream).await, read_rversion).unwrap();
        assert_eq!((header.type_, header.tag), (P9_RVERSION, P9_NOTAG));
        assert_eq!(version.version, "9P2000.L");
        stream.write_all(&root_attach_request()).await.unwrap();
        let (header, attached) =
            decode_message_as(&read_frame(&mut stream).await, read_rattach).unwrap();
        assert_eq!((header.type_, header.tag), (P9_RATTACH, 2));
        assert_ne!(attached.qid.type_ & P9_QTDIR, 0);
        let mut client = Self {
            stream,
            root: attached.qid.path,
        };
        client.getattr(3).await;
        client
    }

    async fn getattr(&mut self, tag: u16) {
        self.stream
            .write_all(&root_getattr_request(tag))
            .await
            .unwrap();
        let (header, attrs) =
            decode_message_as(&read_frame(&mut self.stream).await, read_rgetattr).unwrap();
        assert_eq!((header.type_, header.tag), (P9_RGETATTR, tag));
        assert_eq!(attrs.valid & P9_GETATTR_BASIC, P9_GETATTR_BASIC);
        assert_eq!(attrs.qid.path, self.root);
        assert_ne!(attrs.qid.type_ & P9_QTDIR, 0);
    }
}

/// Run this release test in isolation. See docs/connection-cost.md.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "manual sustained 20,000-client TCP capacity gate"]
async fn tcp_capacity() {
    let setting = |name: &str, default: usize| {
        std::env::var(name).map_or(default, |v| v.parse().expect("unsigned integer"))
    };
    let count = setting("P9_CAPACITY_LINKS", 20_000);
    let seconds = setting("P9_CAPACITY_SECONDS", 60);
    let idle = setting("P9_CAPACITY_IDLE_SECONDS", 5);
    assert!((1..=300).contains(&idle));
    assert!((GROUPS..=20_000).contains(&count) && (2..=300).contains(&seconds));

    let server = Arc::new(
        P9Server::bind(
            MemoryFs::empty(),
            P9ServerOptions {
                host: "127.0.0.1".to_owned(),
                port: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let serving = server.clone();
    let task = tokio::spawn(async move { serving.serve().await });
    let mut groups: Vec<Vec<Client>> = (0..GROUPS).map(|_| Vec::new()).collect();
    let setup = Instant::now();
    timeout(Duration::from_secs(120), async {
        let mut ports = 16_384..=u16::MAX;
        for i in 0..count {
            groups[i % GROUPS].push(Client::connect(addr, &mut ports).await);
        }
    })
    .await
    .expect("all clients negotiated, attached and warmed within two minutes");
    assert_eq!(server.connection_count().unwrap(), count);
    println!(
        "capacity links={count} setup_s={:.3} workers={}",
        setup.elapsed().as_secs_f64(),
        tokio::runtime::Handle::current().metrics().num_workers()
    );

    // Stagger 64 round-robin groups, each at 200 requests/s. Keep the
    // original schedule under load, so queueing is included in latency.
    tokio::time::sleep(Duration::from_millis(500)).await;
    println!("cost idle links={count}");
    let warmup = Instant::now() + Duration::from_secs(idle as u64);
    let start = warmup + Duration::from_secs(WARMUP_SECONDS as u64);
    let end = start + Duration::from_secs(seconds as u64);
    let period = Duration::from_secs(1) / PER_SECOND as u32;
    let mut workers = JoinSet::new();
    for (i, mut clients) in groups.into_iter().enumerate() {
        workers.spawn(async move {
            let offset = period * i as u32 / GROUPS as u32;
            let mut ticks = interval_at(warmup + offset, period);
            let mut buckets = vec![0; seconds];
            let mut latency_us = Vec::with_capacity(seconds * PER_SECOND);
            let links = clients.len();
            for n in 0..(WARMUP_SECONDS + seconds) * PER_SECOND {
                let scheduled = ticks.tick().await;
                if Instant::now() >= end {
                    break;
                }
                // Increment tags independently per connection.
                clients[n % links].getattr(4 + (n / links) as u16).await;
                let done = Instant::now();
                if scheduled >= start && (start..end).contains(&done) {
                    buckets[(done - start).as_secs() as usize] += 1;
                    latency_us.push((done - scheduled).as_micros() as u64);
                }
            }
            assert!(
                latency_us.len() >= links,
                "every link must complete a measured GETATTR"
            );
            (clients, buckets, latency_us)
        });
    }
    sleep_until(warmup).await;
    println!("cost warmup seconds={WARMUP_SECONDS}");
    assert_eq!(server.connection_count().unwrap(), count);
    sleep_until(start).await;
    println!("cost active");
    assert_eq!(server.connection_count().unwrap(), count);
    for second in 1..=seconds {
        sleep_until(start + Duration::from_secs(second as u64)).await;
        assert_eq!(server.connection_count().unwrap(), count);
    }
    let mut held = Vec::with_capacity(count);
    let mut rates = vec![0; seconds];
    let mut latency_us = Vec::with_capacity(seconds * GROUPS * PER_SECOND);
    while let Some(worker) = timeout_at(end + Duration::from_secs(5), workers.join_next())
        .await
        .expect("GETATTR load timed out")
    {
        let (clients, buckets, samples) = worker.unwrap();
        held.extend(clients);
        for (rate, n) in rates.iter_mut().zip(buckets) {
            *rate += n;
        }
        latency_us.extend(samples);
    }
    assert_eq!(held.len(), count);
    assert_eq!(server.connection_count().unwrap(), count);
    let n = latency_us.len();
    println!("cost done requests={n} seconds={seconds}");
    let close = Instant::now();
    timeout(Duration::from_secs(30), server.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(server.connection_count().unwrap(), 0);
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(held);
    let close_s = close.elapsed().as_secs_f64();
    latency_us.sort_unstable();
    let min = rates.iter().min().unwrap();
    println!(
        "capacity seconds={seconds} offered_rps={} verified={n} mean_rps={:.1} min_rps={min} p50_us={} p99_us={} close_s={close_s:.3} per_second={rates:?}",
        GROUPS * PER_SECOND,
        n as f64 / seconds as f64,
        latency_us[n / 2],
        latency_us[n * 99 / 100]
    );
    assert!(
        *min >= MIN_RPS,
        "every second must sustain {MIN_RPS} verified GETATTR/s"
    );
}
