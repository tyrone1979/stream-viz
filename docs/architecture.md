# Architecture

The probe is four pieces in a line: a load generator writes frames, an adapter
carries them into the system under test, the same adapter carries them back, and a
sink folds them into a view while counting everything it does. Checks read the
counters afterwards. Nothing in that line knows about Kafka, NATS, etcd or Redis
except the adapter. A recording, when one is named, only fills the payload. The
reader recognises the file format and the layout can still be overridden. See
[`datasets.md`](datasets.md).

```
loadgen.py        spec.py         adapters/*.py        sink.py         checks.py
   │                 │                  │                 │                │
 produce ────▶ publish ────▶ wire ────▶ transport ────▶ push ────▶ fold ────▶ checks
  t_produce                                  │        counters      view      verdict
                                             └──────────▶ deliver
```

## One run, in order

`runner.run` fixes the sequence so that a number in a record always comes from the
same set of operations:

1. **open** the adapter: connect, create a per-run namespace (topic, stream, key),
   and wait until the consumer has a usable fetch position. Waiting matters: a
   consumer that joins during the load charges the join to the first frame's
   latency and turns a healthy system into a `latency_sla` failure.
2. **start** the sink: one thread, one tick, `capacity` samples per tick.
3. **start** consuming: adapter threads call `sink.push`.
4. **offer load** for `duration_s`, then a short tail at `tail_rate` (default 20/s
   for 2 s) — a live source does not stop dead, and the tail is what lets
   `recovery` observe the view coming back inside budget.
5. **settle**: wait until every produced frame has reached the sink. Frames still
   in the transport are not loss, they are unobserved delivery. If the transport
   goes quiet with frames outstanding, they are attributed to the system; if it is
   still moving when the budget expires, the run says so and stops blaming anyone.
6. **close** the path, then **stop** the sink: remaining queued samples are counted
   as `shutdown_discards`, never silently dropped.
7. **evaluate** the checks and write one JSON record.

## The counters and the identity

```
produced = folded + sink_loss + system_loss + malformed
```

* `produced` — frames the load generator created;
* `offered` — frames the sink was handed (so `produced - offered` left the system
  nowhere, i.e. `system_loss` when the transport is quiet);
* `admitted` — frames accepted into the queue;
* `folded` — frames that reached the view;
* `sink_loss = dropped_fifo + dropped_hardcap + dropped_block_timeout
  + shutdown_discards + residual`.

`folded` counts samples that reached the view, not samples that were admitted: a
sample can be admitted and then evicted before the fold loop touches it. This is
why the accounting uses three stages instead of two — with two, an eviction would
be counted twice and `conservation` would fail on a healthy run.

The identity is checked by the `conservation` check on every run. It is what makes
the other checks trustworthy: if frames leaked between the two halves of the
measurement, the identity breaks and the run is not interpreted at all.

## Staleness, precisely

`staleness` is measured per non-empty fold:

```
staleness = t_fold_end - max(t_produce of the samples in that fold)
```

so it is the age of the *newest* thing on screen at the moment the screen was
redrawn. A fold that moves one old sample and nine fresh ones is fresh; a fold that
moves nothing is not measured at all (there is no view update to be stale).

This choice is what separates the two failure modes. Under `drop_oldest` at high
load the view stays young and loses data; under `block` it keeps every sample and
the view ages. Both are visible in the same run.

## Why the load generator integrates

`loadgen` accumulates `rate(t) * dt` and emits whole frames, so a rate change, a
burst or an outage does not need a timer per frame and the offered load stays
accurate to within one batch. Bursts multiply the rate inside a window rather than
sending a spike, which keeps `rho` meaningful.

## Adapters

An adapter implements five methods (`open`, `publish`, `start_consume`, `flush`,
`close`) plus optional `stats`. It owns everything protocol-specific: serialisation,
per-run namespaces, consumer configuration. It never sees the sink, the checks or
the counters.

Two rules come from experience and are worth repeating here:

* **A per-run namespace is not optional.** A shared topic or stream replays the
  history of earlier runs into the new consumer group; the symptom is a run that
  offers 20 frames and receives 2,418.
* **Do not read consumer state from another thread.** In the Kafka client,
  `committed()` and `assignment()` from the main thread deadlock against `poll()`
  in the consume thread. Counters are kept in Python instead.

## Mutants

`mutants.py` wraps an adapter (or the sink) and breaks one property on purpose:
`silent_drop`, `duplicate`, `reorder`, `delay`, `outage` on the transport,
`stale_view` on the sink. Everything else — transport, serialisation, timing —
stays identical to a healthy run, so a check that fires can only be explained by
the planted fault. This is how the tool reports detection as a number.
