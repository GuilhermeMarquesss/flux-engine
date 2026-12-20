# Local measurements

Linux containers on Docker Desktop, Rust stable 1.100.1, release profile,
container-local temporary storage. The Python 3.13 client and server ran in
one container over loopback. Each row used a fresh server, 200 successful
appends and one persistent HTTP connection per producer. No warm-up or client
retries. The key varies by producer and sequence. Consumers remained active.

| Payload bytes | Producers | Events/s | p50 ms | p95 ms | File growth bytes | Peak server RSS KiB |
|---:|---:|---:|---:|---:|---:|---:|
|128|1|52.7|18.892|25.268|2673760|6008|
|128|4|163.9|21.668|30.619|2665520|10336|
|4096|1|42.4|21.370|28.419|5868040|6124|
|4096|4|123.6|26.846|74.152|5868040|6112|

Latency covers POST through response body read. Throughput ends at the last
response. Growth sums logical file lengths including SQLite and WAL after
checkpoint catch-up, relative to startup. Peak RSS uses Linux VmHWM.
Four producers increased throughput in both runs. The 4 KiB p95 also rose
from 28.4 to 74.2 ms. This short sample cannot establish sustained capacity.

Criterion measured synchronous appends without HTTP or consumers. Central
estimates were 14.575 ms for 128 bytes and 11.302 ms for 4096 bytes. The
reported intervals were 9.222–28.707 and 10.536–12.191 ms respectively.
Both had outliers. These intervals overlap.

## Reproduce on Linux

Use a free loopback port 3000 and Python 3 with SQLite. The scripts create
temporary directories. Filesystem flush behavior strongly affects results.

```sh
cargo build --locked --release --workspace
export PATH="$PWD/target/release:$PATH"
python3 tests/acceptance.py
python3 benches/http_load.py
cargo bench --locked --bench segments -- --warm-up-time 1 --measurement-time 2
```
