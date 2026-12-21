# streamviz-probe

**Measure what a live view loses and how old it is, from outside the system.**

A dashboard, a monitoring wall, a trading ticker or an operator console consumes a
stream and folds it into a view. When the consumer cannot keep up, two different
things go wrong and they are easy to confuse:

* **loss** — samples that never reach the view;
* **staleness** — samples that reach it, but long after they were produced.

`svprobe` is a black-box probe for both. It attaches to a running system as an
ordinary client, writes frames with a timestamp of its own, consumes them back
through a consumer whose bounded queue and fold rate you control, and then decides
**PASS** or **FAIL** against a contract you declare. It never instrumentates,
patches or imports the system under test.

```
                svprobe (probe host)                        system under test
   ┌──────────────────────────────────────┐          ┌───────────────────────────┐
   │ load generator ──publish──▶ adapter ─┼─────────▶│  Kafka / NATS / etcd /    │
   │        (t_produce stamped)           │          │  Redis / your system      │
   │                                      │          │                           │
   │ fold loop ◀──adapter ◀──subscribe────┼◀─────────│                           │
   │   │  bounded queue + policy          │          └───────────────────────────┘
   │   ▼                                  │
   │ view + counters ──▶ checks ──▶ PASS/FAIL
   └──────────────────────────────────────┘
```

## Why a separate tool

The measurements that matter for a live view are end-to-end and they belong to the
deployment, not to a unit test: they depend on the broker, the client library, the
network, the consumer's queue policy and the consumer's fold rate all at once. A
probe that sits outside can be pointed at any of them without a code change, and
can be pointed at two of them and compared.

## Repository layout

The repository *is* the tool: the package sits at the top level, and everything that
is not needed to run it is in its own directory.

```
streamviz_probe/          the package (adapters, sink, checks, report, web UI)
campaigns/                run matrices: contract, overload, mutation, extended*, recording*
docs/                     quickstart, architecture, checks, datasets, adapters, engines
tests/                    the unit tests (no external service needed)
scripts/                  the Spark/Flink engine jobs, SUT start/stop, the fault and lag campaigns
report/                   the generated report and its figures
measurements/recordings/  the MIT-BIH and SKAB files used by the recording campaigns
measurements/runs/        every record the evaluation produced, as plain JSON
```

Nothing under `measurements/` is read at run time: it is the evidence, and the report
is rebuilt from it without touching a system.

## Install

```bash
pip install streamviz-probe              # core, no third-party dependencies
pip install "streamviz-probe[all]"       # every adapter client, plus matplotlib and numpy
pip install "streamviz-probe[report]"    # + matplotlib, numpy, for `svprobe report`
pip install "streamviz-probe[datasets]"  # HDF5, MATLAB and miniSEED recordings
```

Python 3.10+. The core package needs nothing outside the standard library, so the
loopback adapter, the checks, and the delimited / JSON / NumPy / WFDB / EDF
readers run anywhere.

## First run, no server needed

```bash
svprobe selfcheck
```

Four policies against the in-process adapter, no external service:

```
  drop_oldest  PASS
  drop_newest  PASS
  block        PASS
  unbounded    PASS
selfcheck PASS
```

## Replay a recording

A run can fill each frame with one sample from a real file. The probe still writes
the sequence number, the channel and the produce time, so loss and staleness are
measured the same way as on a synthetic payload. The format is recognised from the
file; `svprobe inspect` prints the layout, and every recognised field can be
overridden.

```bash
svprobe inspect measurements/recordings/100.hea
svprobe run --sut loopback --dataset measurements/recordings/100.hea \
            --rate 200 --duration 4
svprobe inspect measurements/recordings/skab-valve1-1.csv
svprobe run --sut loopback --dataset measurements/recordings/skab-valve1-1.csv \
            --dataset-option columns=Accelerometer1RMS,Accelerometer2RMS,Current,Pressure \
            --rate 200 --duration 4
```

Delimited text, JSON, JSON Lines, NumPy, WFDB and EDF are read with the standard
library. HDF5, MATLAB and miniSEED need `streamviz-probe[datasets]`. Channel names
and indices are both accepted. Details are in
[`docs/datasets.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/datasets.md).

## Against a real system

```bash
# 400 samples/s for 8 s into Kafka, consumer queue of 8, drop the oldest on overflow
svprobe run --sut kafka --address 10.0.0.5:19092 \
            --rate 400 --duration 8 --capacity 8 --policy drop_oldest
```

```
produced 3199  delivered 1180  sink_loss 2019  system_loss 0
rho 1.0  p95 staleness 5.2 ms  p99 latency 31.4 ms  folds 400

  verdict: PASS   (kafka_drop_oldest_c8_r400_n8s_x0)
  ok   conservation       ...
  ok   no_system_loss     ...
  ...
```

Exit code is `0` on PASS, `1` on FAIL, `2` if the run could not be executed — so it
drops into CI as is.

The fold loop drains at most one queue's worth per tick, so by default the fold rate
is `capacity / tick`. `--fold-batch N` (or `fold_batches` in a campaign matrix) fixes
the frames folded per tick instead, which keeps the fold rate constant while the
queue depth varies.

Adapters, each taking `--address host:port`:

| category | `--sut` | client |
|---|---|---|
| in-process | `loopback` | none (self-check) |
| log / stream store | `kafka`, `redis` (Streams), `nats` (JetStream, or `--option core=true`), `etcd` (gRPC watch) | confluent-kafka, redis, nats-py, etcd3 |
| message broker | `amqp` (RabbitMQ), `mqtt` (any broker), `rocketmq` | pika, paho-mqtt, rocketmq |
| stream engine | `spark` (Structured Streaming), `flink` (Table API) | confluent-kafka + a deployed job |

The two engines are measured end to end: the probe publishes into the job's input
topic and consumes from its output topic, so the number is the age of a record that
survived the engine. Their jobs live in `scripts/engines/` (about thirty lines
each); the topics are pinned because the job subscribes by name at start-up.

## The declared contract

A run is judged against thresholds you state, not against defaults baked into the
code:

| check | question |
|---|---|
| `conservation` | does `produced = folded + sink_loss + system_loss + malformed` close? |
| `no_system_loss` | did the system deliver every frame it was handed? |
| `ordering` | were any frames reordered or duplicated? |
| `freshness_sla` | is the folded view, at p95, younger than the budget? |
| `latency_sla` | is p99 produce-to-consume latency inside the budget? |
| `recovery` | after the load stops, does the view return to budget in time? |
| `view_freeze` | during the load, did the view ever go longer than the budget without an update? |
| `view_consistency` | does the view hold the newest sample it has folded? |
| `fold_liveness` | is the fold loop still ticking? |

`conservation` is the one that makes the others trustworthy: it is an identity over
the probe's own counters, so a check cannot quietly pass because frames went
missing between the two halves of the measurement. Frames still in flight at the
end of a run are waited for; if the transport is still moving when the budget runs
out, the run says so and `no_system_loss` becomes advisory rather than blaming the
system for the probe's own impatience.

## Campaigns

One run answers a question about one configuration. A campaign is a matrix of them,
written to JSON and stored as plain records, so a report can be rebuilt without
re-running anything:

```bash
svprobe campaign --config campaigns/contract.json --out runs/contract
svprobe report   --runs runs/contract --out report/
svprobe rescore  --runs runs/contract --write   # re-apply the current checks to stored records
```

`campaigns/` holds the matrices used in the evaluation: `contract.json`
(each system against its own SLA), `overload.json` (offered load above the fold
rate, characterising where the loss lands) and `mutation.json` (planted faults, to
measure what the checks detect), plus `extended*.json` — the same three shapes over
the brokers and engines added later (AMQP, MQTT at two QoS levels, RocketMQ, Spark,
Flink). `recording.json`, `recording-skab.json` and `recording-overload.json`
replay the files in `measurements/recordings/`. Those paths are the lab paths
(`/opt/svprobe/recordings/`); point `dataset_path` at a local copy before running
them here. A system entry may declare its own `sla` when the deployment cannot
meet the broker budget.

The fault and lag campaigns need a second host whose systems can be crashed,
delayed and partitioned, so they are driven over SSH rather than by
`svprobe campaign`. `scripts/faults/` holds both plans (`faults.json`, `lag.json`),
the fault injector that runs on the system host (`fault.sh`), the per-run driver
that runs on the probe host (`faultrun.py`) and the orchestrator:

```bash
export SVPROBE_SUT_HOST=sut.example SVPROBE_PROBE_HOST=probe.example
python scripts/faults/orchestrate.py scripts/faults/faults.json   # writes measurements/runs/faults/
python scripts/faults/orchestrate.py scripts/faults/lag.json      # writes measurements/runs/lag/
```

SSH uses your own keys and `known_hosts`. The system addresses in the two plans
are the lab's; on the system host, `fault.sh` takes its addresses and interface
from `SVPROBE_SUT_IP`, `SVPROBE_PROBE_IP` and `SVPROBE_DEV`.

## The same thing in a browser

```bash
svprobe serve --runs runs --campaigns campaigns --port 8765
```

![one run from the UI](https://raw.githubusercontent.com/tyrone1979/stream-viz/main/docs/ui-run.png)

The page opens in Chinese; **EN** switches it to English. Four tabs: configure a
single run (the fields of `svprobe run`, plus the test host and an optional
recording), pick and watch a campaign with per-run progress, browse and filter
every record on disk, and rebuild the report in the page from whichever run
directories you tick. On the run tab, **Inspect** recognises the recording and
fills the format, delimiter, columns and sample rate; changing the path clears
those overrides.

![the report, rebuilt in the page](https://raw.githubusercontent.com/tyrone1979/stream-viz/main/docs/ui-report.png)

The page is `http.server` and one HTML string — standard library only, no build
step. Runs started from it land in `runs/ui/`, so a demo never mixes with a
campaign. It binds `127.0.0.1` by default: anyone who can reach it can start load
against any host the probe can reach, so exposing it is a decision, not a default.

## Planted faults

`--mutant` breaks one property on purpose, on top of a real adapter, so that a
failing check can only be explained by the planted fault:

```bash
svprobe run --sut redis --address 10.0.0.5:6379 --mutant silent_drop \
            --rate 400 --duration 8 --capacity 8
```

`silent_drop`, `duplicate`, `reorder`, `delay`, `outage` wrap the transport;
`stale_view` corrupts the sink's view instead. This is how the tool answers "would
you have caught it?" with a number rather than an opinion.

## Documentation

* [`docs/quickstart.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/quickstart.md) — from install to a first FAIL.
* [`docs/architecture.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/architecture.md) — the run sequence and the counters.
* [`docs/checks.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/checks.md) — every check, its threshold and its blind spots.
* [`docs/datasets.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/datasets.md) — replay a recording; the format is recognised and can be overridden.
* [`docs/writing-an-adapter.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/writing-an-adapter.md) — about 60 lines to add a system.
* [`docs/deploying-the-engines.md`](https://github.com/tyrone1979/stream-viz/blob/main/docs/deploying-the-engines.md) — standing up the Spark and Flink jobs and what breaks.

## What the evaluation measured

Eleven system configurations, all on hardware that is not the probe's own. The
synthetic campaigns are 387 runs. The recording campaigns are a separate set of
66 runs and are not mixed into that total.

| campaign | shape | what it answers |
|---|---|---|
| `contract` + `extended` | 176 runs | does each system meet the contract it promises at half its fold rate? |
| `overload` + `extended-overload` | 192 runs | where does the excess go when the consumer falls behind: queue, drop or age? |
| `mutation` + `extended-mutation` | 19 runs | would the checks have caught a known fault? |
| `recording` | 11 runs | does MIT-BIH record 100 pass the same contract at half the fold rate? |
| `recording-skab` | 11 runs | does the SKAB valve-1 recording pass that contract on eight sensor channels? |
| `recording-overload` | 44 runs | under `block` and capped growth, where does the excess of a real recording go? |

Five further sets of records extend those campaigns:

| records | shape | what it answers |
|---|---|---|
| `repeat-contract` + `repeat-overload` | 220 runs | how far do loss and staleness move across five repetitions of a cell? |
| `depth` | 72 runs | with the fold rate fixed by `fold_batches`, what does the queue depth alone change? |
| `ceiling` + `ceiling-high` | 48 runs | at what offered rate does the probe itself stop keeping up? |
| `faults` | 45 runs | do the checks catch broker crashes, delays and partitions injected on the system host? |
| `lag` | 24 runs | does Kafka consumer lag show the frames a consumer read and then discarded? |

The `faults` and `lag` records were taken with the faults and the lag sampling
driven from outside the probe; each record stores the fault command and its
timestamps, or the sampled lag, next to the probe's own measurements.

The report in [`report/report.md`](https://github.com/tyrone1979/stream-viz/blob/main/report/report.md) is generated from
`measurements/runs/`. It does not need the systems to be up.

## Citing

See [`CITATION.cff`](https://github.com/tyrone1979/stream-viz/blob/main/CITATION.cff). Licensed under MIT.

## Status

Research software: the measurement model and the checks are stable, the adapter set
covers brokers, log stores and stream engines. Version `0.4.2`.
