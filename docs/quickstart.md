# Quickstart

Ten minutes, one system, one FAIL that means something.

## 1. Install

```bash
pip install "streamviz-probe[all]"
```

`[all]` pulls the client libraries for every bundled adapter, plus matplotlib and
numpy for the report. If you only need one system, install just its extra
(`[kafka]`, `[nats]`, `[redis]`, `[etcd]`, `[amqp]`, `[mqtt]`, `[rocketmq]`).
HDF5, MATLAB and miniSEED recordings need `[datasets]`.
The RocketMQ client has no Windows wheel; on Windows install that extra only on
Linux or macOS.

## 2. Check the tool itself

```bash
svprobe selfcheck
```

Runs the four admission policies against the in-process adapter and prints a
verdict per policy. If this fails, the problem is your Python environment, not the
system you wanted to test.

## 3. Point it at a system

You need an address the probe can reach:

| system | typical address | note |
|---|---|---|
| Kafka | `broker:9092` | topic created per run and deleted afterwards |
| NATS JetStream | `server:4222` | `--option core=true` for core NATS |
| Redis | `server:6379` | uses a Stream, one key per run |
| etcd | `server:2379` | gRPC watch, needs the v3 API |

To replay a recording instead of a synthetic payload, name the file. The format
is recognised from the file, and `svprobe inspect` prints the layout. Channel
names and indices are both accepted as overrides:

```bash
svprobe inspect measurements/recordings/100.hea
svprobe run --sut loopback --dataset measurements/recordings/100.hea --rate 200 --duration 4
svprobe run --sut loopback --dataset measurements/recordings/skab-valve1-1.csv \
            --dataset-option columns=Accelerometer1RMS,Current --rate 200 --duration 4
```

```bash
svprobe run --sut nats --address 10.0.0.5:4222 \
            --rate 400 --duration 8 --capacity 8 --policy drop_oldest
```

Reading the output:

```
produced 3199  delivered 1180  sink_loss 2019  system_loss 0
rho 1.0  p95 staleness 5.2 ms  p99 latency 31.4 ms  folds 400

  verdict: PASS
```

* `produced` — frames the load generator created;
* `delivered` — frames that reached the view (folded);
* `sink_loss` — frames the probe's own queue discarded;
* `system_loss` — frames the system never handed over;
* `rho` — offered load divided by the fold service rate (`capacity / tick`).

`rho = 1` means the offered load exactly saturates the consumer you configured. The
next section is how you make that interesting.

## 4. Make it fail

The probe measures the *consumer*, so the interesting failures come from making the
consumer weak or the load hostile.

**A queue that is too small.** Drop capacity to 4 and keep the rate:

```bash
svprobe run --sut redis --address 10.0.0.5:6379 --rate 400 --capacity 4
```

`p95 staleness` jumps, because a small queue can only hold one fold's worth of work.

**A policy that preserves data.** `--policy block` never discards: instead the
view ages. Watch `p95 staleness` and `recovery`:

```bash
svprobe run --sut kafka --address 10.0.0.5:9092 --rate 400 --policy block
```

**A system that drops.** Plant the fault, so you know the answer in advance:

```bash
svprobe run --sut loopback --rate 400 --mutant silent_drop
```

`no_system_loss` fails; nothing else does. If it does not fail, the tool is broken,
not the system.

## 5. Tighten or relax the contract

Thresholds are arguments, not constants:

```bash
svprobe run ... --sla-p95-ms 20 --sla-p99-ms 80 --recovery-budget 1.0 --sla-max-freeze 0.5
```

`--no-sla` turns the four latency checks into advisory ones: they are still
measured and printed, but they no longer decide the verdict. Use it when you are
characterising a system rather than judging it.

## 6. Scale out to a campaign

Write a matrix, run it, build a report:

```bash
svprobe campaign --config campaigns/overload.json --out runs/overload
svprobe report   --runs runs/overload --out report/
```

`report/` gets a Markdown summary and the figures; the JSON records are the primary
artefact and everything else is derived from them.

## 7. Or drive the same thing from a browser

```bash
svprobe serve --runs runs --campaigns campaigns --port 8765
```

Open `http://127.0.0.1:8765/`. The page has four tabs:

The page opens in Chinese. **EN** switches the labels to English.

| tab | what it does |
|---|---|
| single run | the same fields as `svprobe run`, plus the test host IP and port and an optional recording; **Inspect** fills the recognised layout; shows the verdict, every check with its limit, and the raw record |
| campaigns | lists `campaigns/*.json` with each system's address, shows how many runs each will expand to, starts one against the host IP on the page, shows per-run progress |
| records | every run record on disk, filterable; click a row for the record |
| report | tick the run directories, rebuild the report in the page, download the Markdown |

The UI is `http.server` from the standard library plus one HTML string — no
framework, no build step, nothing to install. Runs started from the page are
written under `runs/ui/`, so a demo run never mixes with a campaign.

It binds `127.0.0.1` by default because anyone who can reach it can start load
against any host the probe can reach. `--host 0.0.0.0` is deliberate, not a
default.

Figures in the report need matplotlib; without it the page says so and shows the
tables only.

