use super::*;

fn event() -> Event {
    Event {
        event_id: Uuid::from_u128(1),
        timestamp: 1700000000000,
        schema_version: 1,
        payload: "order-α".into(),
    }
}

fn frame() -> Vec<u8> {
    codec::encode(&Record {
        topic: "orders".into(),
        partition: 2,
        offset: 0,
        event: event(),
    })
    .unwrap()
}

#[test]
fn framing_and_truncation() {
    let bytes = frame();
    let n = bytes.len() - 8;
    assert_eq!(bytes[..4], (n as u32).to_le_bytes());
    assert_eq!(
        bytes[n + 4..],
        crc32fast::hash(&bytes[4..n + 4]).to_le_bytes()
    );
    assert_eq!(codec::decode(&bytes[..]).unwrap().event, event());
    for end in 0..bytes.len() {
        assert!(
            matches!(codec::decode(&bytes[..end]),Err(Error::Io(e)) if e.kind()==std::io::ErrorKind::UnexpectedEof)
        );
    }
}

#[test]
fn rejects_invalid_lengths_and_corruption() {
    for len in [0, codec::MAX_BODY as u32 + 1, u32::MAX] {
        assert!(matches!(
            codec::decode(&len.to_le_bytes()[..]),
            Err(Error::Size)
        ));
    }
    for index in [4, frame().len() - 1] {
        let mut bytes = frame();
        bytes[index] ^= 1;
        assert!(matches!(codec::decode(&bytes[..]), Err(Error::Checksum)));
    }
}

#[test]
fn exact_fit_rotation_and_random_reads() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let cap = frame().len() as u64 * 2;
    let mut log = Partition::create(&dir, "orders", 2, cap).unwrap();
    for i in 0..5 {
        assert_eq!(log.append(event()).unwrap(), i);
    }
    assert_eq!(
        fs::read_dir(&dir)
            .unwrap()
            .filter(|e| e
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "log"))
            .count(),
        3
    );
    assert_eq!(segment(&dir, 0).metadata().unwrap().len(), cap);
    for i in [4, 1, 3, 0, 2] {
        let r = log.read(i).unwrap();
        assert_eq!(r.offset, i);
        assert_eq!(r.event, event());
    }
    for i in [5, u64::MAX] {
        assert!(matches!(log.read(i), Err(Error::Offset)));
    }
    let mut data = fs::read(segment(&dir, 2)).unwrap();
    data[5] ^= 1;
    fs::write(segment(&dir, 2), data).unwrap();
    assert!(matches!(log.read(2), Err(Error::Checksum)));
}

#[test]
fn validation_preserves_offset() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    for topic in ["", "../x", "a b", &"x".repeat(129)] {
        assert!(matches!(
            Partition::create(&dir, topic, 2, 512),
            Err(Error::Topic)
        ));
    }
    let mut log = Partition::create(&dir, "orders", 2, 512).unwrap();
    for len in [512, codec::MAX_BODY] {
        assert!(matches!(
            log.append(Event {
                payload: "z".repeat(len),
                ..event()
            }),
            Err(Error::Size)
        ));
    }
    assert_eq!(log.append(event()).unwrap(), 0);
    assert!(Partition::create(&dir, "orders", 2, 512).is_err());
}

#[test]
fn failed_rotation_never_overwrites_or_acknowledges() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let mut log = Partition::create(&dir, "orders", 2, frame().len() as u64).unwrap();
    log.append(event()).unwrap();
    fs::write(segment(&dir, 1), b"existing").unwrap();
    assert!(matches!(log.append(event()), Err(Error::Io(_))));
    assert!(matches!(log.append(event()), Err(Error::Unavailable)));
    assert!(matches!(log.read(1), Err(Error::Offset)));
    assert_eq!(log.read(0).unwrap().event, event());
    assert_eq!(fs::read(segment(&dir, 1)).unwrap(), b"existing");
}

#[test]
fn restart_and_exclusive_writer() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let cap = frame().len() as u64 * 2;
    let mut log = Partition::create(&dir, "orders", 2, cap).unwrap();
    for _ in 0..5 {
        log.append(event()).unwrap();
    }
    assert!(matches!(
        Partition::open(&dir, "orders", 2, cap),
        Err(Error::Busy)
    ));
    drop(log);
    let mut log = Partition::open(&dir, "orders", 2, cap).unwrap();
    assert_eq!(log.append(event()).unwrap(), 5);
    for i in 0..6 {
        assert_eq!(log.read(i).unwrap().event, event());
    }
}

#[test]
fn every_incomplete_tail_boundary() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let mut log = Partition::create(&dir, "orders", 2, 4096).unwrap();
    log.append(event()).unwrap();
    log.append(event()).unwrap();
    drop(log);
    let path = segment(&dir, 0);
    let full = fs::read(&path).unwrap();
    for end in frame().len() + 1..full.len() {
        fs::write(&path, &full[..end]).unwrap();
        let mut log =
            Partition::open(&dir, "orders", 2, 4096).unwrap_or_else(|e| panic!("cut {end}: {e}"));
        assert_eq!(log.read(0).unwrap().event, event());
        assert_eq!(log.append(event()).unwrap(), 1);
        assert_eq!(fs::read(&path).unwrap(), full);
    }
}

#[test]
fn corruption_fails_without_modifying_data() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let mut log = Partition::create(&dir, "orders", 2, 4096).unwrap();
    for _ in 0..3 {
        log.append(event()).unwrap();
    }
    drop(log);
    let path = segment(&dir, 0);
    let full = fs::read(&path).unwrap();
    let n = frame().len();
    for i in [n + 1, n + 8, full.len() - 1] {
        let mut bytes = full.clone();
        bytes[i] ^= 2;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            Partition::open(&dir, "orders", 2, 4096),
            Err(Error::Corrupt { .. })
        ));
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn invalid_layout_and_interior_truncation() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let cap = frame().len() as u64;
    let mut log = Partition::create(&dir, "orders", 2, cap).unwrap();
    log.append(event()).unwrap();
    log.append(event()).unwrap();
    drop(log);
    assert!(matches!(
        Partition::open(&dir, "orders", 3, cap),
        Err(Error::Corrupt { .. })
    ));
    fs::write(segment(&dir, 0), [1, 2]).unwrap();
    assert!(matches!(
        Partition::open(&dir, "orders", 2, cap),
        Err(Error::Corrupt { .. })
    ));
    assert_eq!(fs::read(segment(&dir, 0)).unwrap(), [1, 2]);
    fs::remove_file(segment(&dir, 0)).unwrap();
    assert!(matches!(
        Partition::open(&dir, "orders", 2, cap),
        Err(Error::Layout)
    ));
}

#[test]
fn process_kill_restart() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    const KEY: &str = "FLUX_TEST_CHILD_DIR";
    if let Some(dir) = std::env::var_os(KEY) {
        let dir = PathBuf::from(dir);
        let mut log = Partition::create(&dir, "orders", 2, 4096).unwrap();
        log.append(event()).unwrap();
        log.active
            .as_mut()
            .unwrap()
            .write_all(&frame()[..20])
            .unwrap();
        fs::write(dir.with_extension("ready"), b"ack").unwrap();
        loop {
            std::thread::park();
        }
    }
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::process_kill_restart"])
        .env(KEY, &dir)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !dir.with_extension("ready").exists() && Instant::now() < deadline {
        assert!(child.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(dir.with_extension("ready").exists());
    let mut log = Partition::open(&dir, "orders", 2, 4096).unwrap();
    assert_eq!(log.read(0).unwrap().event, event());
    assert_eq!(log.append(event()).unwrap(), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn disk_full_does_not_publish_offset() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("p");
    let mut log = Partition::create(&dir, "orders", 2, 4096).unwrap();
    log.active = Some(File::options().write(true).open("/dev/full").unwrap());
    assert!(
        matches!(log.append(event()),Err(Error::Io(e)) if e.kind()==std::io::ErrorKind::StorageFull)
    );
    assert!(matches!(log.read(0), Err(Error::Offset)));
    drop(log);
    assert_eq!(
        Partition::open(&dir, "orders", 2, 4096)
            .unwrap()
            .append(event())
            .unwrap(),
        0
    );
}
