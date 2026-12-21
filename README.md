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
streamviz_probe/     the package (adapters, sink, checks, report, web UI)
campaigns/           run matrices: contract, overload, mutation, extended*
docs/                quickstart, architecture, checks, adapters, engine deployment
tests/               the unit tests (no external service needed)
scripts/             the Spark/Flink engine jobs, SUT start/stop, server-side SUT start/stop
report/              the generated report and its figures
measurements/runs/   every record the evaluation produced, as plain JSON
paper/probe/         the manuscript and the tables built from those records
dist/                the release archive
```

Nothing under `measurements/` is read at run time: it is the evidence, and the report
and the manuscript tables are rebuilt from it without touching a system.

## Install

```bash
pip install streamviz-probe            # core, no third-party dependencies
pip install "streamviz-probe[all]"     # every adapter client, plus matplotlib and numpy
pip install "streamviz-probe[report]"  # + matplotlib, numpy, for `svprobe report`
```

Python 3.10+. The core package needs nothing outside the standard library, so the
loopback adapter and the checks run anywhere.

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
```

`campaigns/` holds the matrices used in the evaluation: `contract.json`
(each system against its own SLA), `overload.json` (offered load above the fold
rate, characterising where the loss lands) and `mutation.json` (planted faults, to
measure what the checks detect), plus `extended*.json` — the same three shapes over
the brokers and engines added later (AMQP, MQTT at two QoS levels, RocketMQ, Spark,
Flink). A system entry may declare its own `sla` when the deployment cannot meet
the broker budget.

## The same thing in a browser

```bash
svprobe serve --runs runs --campaigns campaigns --port 8765
```

![one run from the UI](https://raw.githubusercontent.com/tyrone1979/stream-viz/main/docs/ui-run.png)

Four tabs: configure a single run (the fields of `svprobe run`), pick and watch a
campaign with per-run progress, browse and filter every record on disk, and rebuild
the report in the page from whichever run directories you tick.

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

Eleven system configurations, all on hardware that is not the probe's own, in six
campaigns (387 runs, about an hour of wall clock):

| campaign | shape | what it answers |
|---|---|---|
| `contract` | 176 runs | does each system meet the contract it promises at half its fold rate? |
| `overload` | 156 runs | where does the excess go when the consumer falls behind: queue, drop or age? |
| `mutation` | 19 runs | would the checks have caught a known fault? |
| `extended*` | the same three shapes over AMQP, MQTT, RocketMQ, Spark, Flink | does the answer survive a different transport, and a different delivery model? |

The report in [`report/report.md`](https://github.com/tyrone1979/stream-viz/blob/main/report/report.md) is generated from
`measurements/runs/`; the manuscript uses the same records. Neither needs the
systems to be up.

## Citing

See [`CITATION.cff`](https://github.com/tyrone1979/stream-viz/blob/main/CITATION.cff). Licensed under MIT.

## Status

Research software: the measurement model and the checks are stable, the adapter set
covers brokers, log stores and stream engines. Version `0.3.0`.
