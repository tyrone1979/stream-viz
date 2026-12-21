# Changelog

## 0.4.2 — 2026-12-21

Accounting edge cases, and the fault and lag campaigns in the repository.

### Measurement

* `system_loss` no longer counts duplicate deliveries as handed frames, so a
  redelivery cannot hide a lost frame; `conservation` compares with
  `produced + duplicate_deliveries`.
* A frame offered once the sink has begun to stop is a `shutdown_discard`
  instead of a queued frame nobody counts. A blocked producer is released when
  the sink stops.
* The MQTT, RocketMQ and loopback adapters hand their client-side buffer to the
  sink before closing.
* Delivery latencies and discard ages are thinned evenly across the run when a
  record holds more than 50,000 of them; earlier records keep the first 50,000,
  which covers only the start of a fast run.
* `tick_measured_s` is the mean interval between fold ticks, not the nominal tick.
* The load generator carries at most one second of unpublished load, and drops
  the main phase's backlog when the tail starts.
* The `outage` mutant times its window from the first publish rather than from
  construction.

### Campaigns

* A hand-written `runs` entry gets a constant load unless its `load` block sets
  `burst_factor`. `mutation.json` and `extended-mutation.json` now say
  `burst_factor: 3`, which they always ran with.
* `scripts/faults/` holds the fault and lag campaigns: both plans, the fault
  injector, the per-run driver and an SSH orchestrator that reads no credentials.

### Records

* `svprobe rescore` over all 818 records in `measurements/runs/` changes no
  check and no verdict.

## 0.4.1 — 2026-12-21

A view that stops updating fails the contract.

### Checks

* `view_freeze` reports the longest interval of the load window without a view
  update, window edges included, and fails it against `sla_max_freeze_s`
  (`--sla-max-freeze`, `max_freeze_s` in a campaign's `sla`, a field on the local
  page; default 1 s). Like the other latency checks it is advisory under
  `--no-sla`. Staleness is scored on the folds that happen, so a partition that
  froze the view and then healed used to pass.
* `svprobe rescore --runs DIR [--write]` re-applies the current checks to stored
  records without touching the measurements.

### Records

* Every record in `measurements/runs/` carries the new check. Six runs change
  verdict, all 3 s partitions of NATS core and Redis, which now fail on
  `view_freeze`; no other verdict moves.

## 0.4.0 — 2026-12-21

The fold rate and the queue depth can be set apart.

### Measurement

* `SinkSpec.fold_batch`, `svprobe run --fold-batch N` and `fold_batches` in a
  campaign matrix fix the frames folded per tick. The default, 0, keeps the
  previous behaviour of folding up to one queue's worth, so the fold rate stays
  `capacity / tick_s`. The reported service rate uses the fold batch when it is set,
  and run slugs gain an `f<N>` part.

### Records

* `measurements/runs/` adds the repetition, queue-depth, capacity, real-fault and
  consumer-lag records, with the campaign files of the first three in `campaigns/`.

## 0.3.0 — 2026-12-21

A run can replay a real recording. The format is recognised from the file, the
web UI can inspect and override that layout, and the probe still writes the
sequence number, the channel and the produce time.

### Recordings

* `svprobe inspect` and the dataset card on the local page recognise delimited
  text, JSON, JSON Lines, NumPy, WFDB and EDF. HDF5, MATLAB and miniSEED are
  recognised from their headers and read when `streamviz-probe[datasets]` is
  installed.
* Channel names and indices are both accepted as overrides, including the names
  the recogniser itself fills in. Changing the recording path clears the previous
  format and column overrides.
* Campaign files may set `dataset_path`, `dataset_format` and `dataset_options`
  under `load`.

### Measurement

* Spark Structured Streaming runs in continuous mode with a 1 ms Kafka fetch
  wait, and both engines use the broker budget of 50 ms. Spark's Kafka sink
  remains at-least-once.

## 0.2.0 — 2026-12-18

Brokers and stream engines: the adapter set grows from five systems to nine
products / eleven configurations, and the tool is measured against all of them (387
records in the report, 192 of them in the four-policy overload campaign).

### Repository

* The package now *is* the repository: `probe/` was flattened into the root, the
  earlier StreamViz dashboard study is retired (recoverable at tag
  `archive/streamviz-1.0`), and the evaluation records and the generated report
  each have one directory (`measurements/runs/`, `report/`).

### Adapters

* `amqp` (RabbitMQ 3.12) — queue per run, publish and consume on separate
  connections, readiness proven by a sentinel read back with `basic_get`.
* `mqtt` (mosquitto 2.0) — topic per run, `qos=0` or `1`; the sentinel is published
  only after the SUBACK, because `subscribe()` returns before the subscription
  actually exists.
* `rocketmq` (5.5.0) — topic and group per run. The binding hands the body to
  `librocketmq` as a C string, so frames are base64-wrapped (a body that starts
  with 0 is rejected as empty, an embedded 0 truncates it). The topic is created by
  an acknowledged send *before* the consumer subscribes: a consumer that subscribes
  to a topic the broker does not have yet waits out a 30 s route refresh.
* `spark`, `flink` — measured end to end through a deployed job
  (`scripts/engines/`), pinned input/output topics, consumer at `latest`. Spark's
  Kafka sink is at-least-once and its floor is the micro-batch trigger, so a campaign
  may declare a per-system SLA instead of the broker's 50 ms.

### Measurement

* The warm-up frame now travels on a reserved channel (`wire.WARMUP_CHANNEL`) that
  the sink ignores. Without it, a system that delivered the warm-up twice (Spark's
  at-least-once sink did) was reported as duplicating sample 0 and the accounting
  showed `system_loss = -1`.
* Campaigns accept a per-system `sla` block, merged over the campaign's global one.

### Docs

* `docs/writing-an-adapter.md` rewritten around the ten adapters: the interface per
  method, five rules, a seven-step recipe, the test triangle, a comparison table of
  every adapter and a symptom → cause table built from the defects met here.

### Packaging

* The source distribution now ships `docs/`, `campaigns/`, `scripts/`, `CHANGELOG.md`
  and `CITATION.cff` with the package.
* `[all]` stays installable on Windows: the RocketMQ client has no Windows wheel, so
  that dependency is skipped there. `[report]` asks for `numpy>=1.25`, which current
  matplotlib requires.
* Project URLs point at `https://github.com/tyrone1979/stream-viz`.

## 0.1.0 — 2026-12-18

First public shape of the tool. The measurement model is the part that is meant to
be stable; the adapter set is deliberately small.

### Measurement

* One run is a fixed sequence: open, start sink, consume, offer load, tail, settle,
  close, stop, evaluate. Records are plain JSON.
* Staleness is measured per non-empty fold as
  `t_fold_end - max(t_produce)`, so it is the age of the newest thing on screen.
* Accounting is three-staged (`produced / offered / folded`) and closes on the
  identity `produced = folded + sink_loss + system_loss + malformed`.
* Frames still in flight when the load ends are waited for; if the transport is
  still moving when the budget expires, the run records that and stops attributing
  the remainder to the system.
* Low-rate tail after the main load, so `recovery` is observed rather than inferred.

### Checks

`conservation`, `no_system_loss`, `ordering`, `freshness_sla`, `latency_sla`,
`recovery`, `view_consistency`, `fold_liveness`. Latency checks become advisory
under `--no-sla`; `no_system_loss` becomes advisory for systems documented as lossy
or when the settle budget expires with traffic in flight.

### Adapters

`loopback`, `kafka` (3-broker KRaft), `nats` (JetStream and core), `redis` (Streams),
`etcd` (v3 gRPC watch).

* The Kafka adapter primes the path before the load starts: it waits for a leader to
  be visible to both clients, then pushes one throwaway frame through the producer
  and consumes it before the sink exists. Without that round trip, roughly one run in
  three showed a 0.7--0.8\,s latency spike on its first frames --- the client library
  still in its metadata back-off --- and the run was charged to the system. The time
  it takes is recorded as `warmup_s`.


### Planted faults

`silent_drop`, `duplicate`, `reorder`, `delay`, `outage` on the transport,
`stale_view` on the sink.

### Web UI

`svprobe serve` (also `python -m streamviz_probe serve`) starts a local page on
`127.0.0.1:8765`: configure one run with the same fields as the CLI, start a
campaign and watch per-run progress, browse the records on disk, and rebuild the
report in the page from the directories you tick. Standard library only —
`http.server` plus one embedded HTML string — so the UI adds no dependency and
still works on a machine where only the core package is installed. Runs started
from the page are written to `runs/ui/`. When matplotlib is absent the report is
built without figures and the page says so instead of failing.

### Known limits

* Ordering and no-loss checks are meaningful only for systems that promise them.
* Payload corruption is invisible: the probe measures delivery, not content.
* The Kafka adapter owns its topic per run and deletes it afterwards; on a cluster
  where topic deletion is slow, close dominates the run time.
* Core NATS is at-most-once; run it with `expect_no_system_loss: false`.
* The RocketMQ adapter publishes with `send_oneway` by default, which is
  at-most-once: one frame in ~4,800 was lost at twice the fold rate. Use
  `--option oneway=false` when an acknowledged hand-over is what you want measured.
* RocketMQ frames are base64-wrapped, so the body on the wire is ~4/3 the frame size.
* The two engine adapters need their job deployed and pinned topics, and their
  consumer groups are not deleted; the broker accumulates one inert group per run.
