use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use flux_storage::{Event, Partition};
use uuid::Uuid;

fn segments(c: &mut Criterion) {
    let mut group = c.benchmark_group("durable_append");
    group.sample_size(10);
    for size in [128, 4096] {
        group.throughput(Throughput::Elements(1));
        let root = tempfile::tempdir().unwrap();
        let mut log =
            Partition::create(&root.path().join("orders"), "orders", 0, 64 << 20).unwrap();
        let payload = "x".repeat(size);
        group.bench_function(size.to_string(), |b| {
            b.iter(|| {
                log.append(Event {
                    event_id: Uuid::nil(),
                    timestamp: 0,
                    schema_version: 1,
                    payload: payload.clone(),
                })
                .unwrap()
            })
        });
    }
    group.finish();
}
criterion_group!(benches, segments);
criterion_main!(benches);
