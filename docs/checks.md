# Checks

Nine checks, three kinds: one identity, five contract assertions, three
liveness/consistency assertions. A check is either **deciding** (it can fail the
run) or **advisory** (it is reported and plotted, but does not decide).

The verdict is `PASS` when every deciding check passes.

## `conservation` — deciding

```
produced = folded + sink_loss + system_loss + malformed
```

The probe's own accounting identity. It is not a statement about the system under
test; it is a statement that the measurement is internally consistent. When it
fails, no other check in the record should be believed, so it is decided first and
reported first.

Observed value: `produced`. Limit: the same number, computed the other way.

`system_loss` is the residual `produced − (offered − malformed − duplicate_deliveries)`.
A second delivery of a frame is offered and folded like any other, so it appears
on the left of the identity as well: with duplicates the limit becomes
`produced + duplicate_deliveries`. Subtracting them keeps a redelivery from
cancelling a frame the system lost.

A frame offered after the sink has begun to stop is counted as a
`shutdown_discard`, and adapters that buffer frames inside the client (MQTT,
RocketMQ) hand that buffer to the sink before they close, so a frame the client
already received is never reported as the system's loss.

## `no_system_loss` — deciding, with two qualifications

*Observed:* `system_loss` — frames handed to the system that never came back.
*Limit:* `0`.

Two qualifications, both about honesty rather than leniency:

* A system documented as lossy (core NATS, at-most-once) is run with
  `expect_no_system_loss: false`, which makes the check advisory. Asserting
  delivery from a system that never promised it would produce a confident,
  meaningless failure.
* If the settle window expires while frames are still arriving, the run cannot say
  whether the remainder was lost or merely late. The check becomes advisory and
  says so in its detail string. A probe that reports its own impatience as the
  system's fault is worse than no probe.

## `ordering` — deciding

*Observed:* `out_of_order + duplicate_deliveries`. *Limit:* `0`.

Sequence numbers are per channel and assigned at production, so a gap is loss and a
backwards step is reordering, independently of what the transport claims. The check
is meaningful only for systems that promise order; run it with
`expect_no_system_loss: false` on those that do not.

## `freshness_sla` — deciding or advisory

*Observed:* p95 of per-fold staleness, in ms. *Limit:* `sla_p95_staleness_ms`
(default 50).

This is the check that corresponds to what a person looking at the screen would
notice. It is advisory when the run is explicitly a characterisation
(`--no-sla` / `enforce_sla: false`), because in that mode breaching the SLA is the
expected outcome.

## `latency_sla` — deciding or advisory

*Observed:* p99 of `t_consume - t_produce`, in ms. *Limit:* `sla_p99_latency_ms`
(default 200).

Distinct from staleness: latency is per frame and includes frames that are later
evicted from the queue without ever being shown. A run can have a fresh view and a
bad p99 latency (many frames arrived late and were dropped), and vice versa.

## `recovery` — deciding or advisory

*Observed:* seconds from the end of the offered load to the first fold inside the
freshness budget, or `never`. *Limit:* `recovery_budget_s` (default 2.0).

Measured after the main load ends and during the low-rate tail, so that "the view
came back" is an observation rather than an inference. If no fold at all happens
after the load ends, the last fold before it decides: a view that was already
inside budget counts as recovered at 0 s.

## `view_freeze` — deciding or advisory

*Observed:* longest interval of the load window, in seconds, without a non-empty
fold, counting the start and the end of the window. *Limit:* `sla_max_freeze_s`
(default 1.0).

Staleness is scored on the folds that happen. A partition that stops delivery
leaves the last sample on screen; when the connection returns, the view resumes
with fresh samples and its p95 staleness stays low. The freeze is the measure of
that pause. Set the limit above a few inter-arrival times of the offered rate: at
200 samples/s a healthy view updates every 20 ms. Stored records can be scored
against it with `svprobe rescore --runs DIR`, which re-applies the current checks
without touching the measurements (`--write` saves the result).

## `view_consistency` — deciding

*Observed:* number of channels whose view does not hold the newest sample the sink
has folded. *Limit:* `0`.

This is the only check that looks at view *content* rather than counters, and it
exists for one bug: a view that keeps redrawing the oldest sample of a window
looks perfectly healthy in every rate and every counter. The `stale_view` mutant
reproduces it; nothing else in the record moves.

## `fold_liveness` — deciding

*Observed:* largest gap between fold ticks, in seconds. *Limit:*
`max(10 * tick, 0.5)`.

Ticks, not folds: an idle view with an empty queue legitimately produces no
non-empty fold for seconds at a time, and counting those as a stall would fail
every quiet run.

## What the checks cannot see

* **Semantic corruption.** A frame whose payload is wrong but whose header is
  intact passes every check. The probe measures delivery, not content.
* **Loss inside a fold.** If the consumer folds ten samples and shows one, the
  probe sees ten folded; whether the view rendered them correctly is out of scope.
* **Clock behaviour of the system.** `t_produce` is taken on the probe host, so the
  system's clock is never trusted — but time spent inside a producer library's
  buffer is counted as latency, which is the intended reading.
* **Anything about a client other than the one used.** The measurement is of
  *this* client, *this* queue and *this* fold rate. That is the point, and it is
  also the limit: the probe can rank configurations, not certify a product.
