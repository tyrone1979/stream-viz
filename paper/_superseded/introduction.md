# Introduction and statement of need (draft, for SoftwareX)

> Numbers cited here are the medians reported in `paper/results.md`
> (§4, Tables 2–3), which in turn come from the archived artefacts in
> `measurements/`.

## 1. The problem is not throughput, it is what the operator is looking at

A real-time acquisition chain has two ends that run at different speeds. The
producer is paced by physics or by a link; the display consumer is paced by how
long it takes to draw a frame. Whenever the second is slower than the first, the
buffer between them fills, and something must be discarded. That decision is
unavoidable, but it is almost always made implicitly — by a queue implementation,
a toolkit default, or an accident of how the consumer was written — and it is
almost never measured.

It matters because the four reasonable answers to "the buffer is full" are not
equivalent. Discarding the oldest entry keeps the display current at the cost of
gaps. Refusing the newest entry keeps the sequence continuous while the display
falls steadily behind. Blocking the producer preserves every sample while
pushing the delay back into the acquisition path. Growing the buffer preserves
everything and moves the cost into memory and per-frame work. These are not
stylistic preferences: at 8 Mbit/s with an 8-frame FIFO, the first two policies
discard an identical 1252 of 1500 display-bound packets (83%) and still differ
by 4.9× in the age of what remains on screen (20.0 ms vs 97.0 ms, §4.1). A
report that quotes only "packets dropped" cannot distinguish them.

The measurement that separates them is not transport latency. In every run
reported here the transport and parse stages are not the bottleneck: ingest p95
is ≈2 ms and `received = parsed = sent`. Staleness — *the age of the newest
sample in a frame, at the moment the frame becomes visible* — reaches 2.2 s on
the same runs. A pipeline can therefore deliver every packet on time and still
show the operator data from two seconds ago. Transport-level metrics are blind
to this by construction, because the loss happens after them.

## 2. Why the existing tools do not answer it

Real-time display is a crowded space, and a reviewer is right to ask why not use
what exists. The tools fall into families that each solve a different problem
(§2 of the paper; capabilities checked against documentation, November 2026):

- **Desktop stream plotters** (PlotJuggler, glScopeClient) optimise interactive
  inspection of live numeric streams. Their buffer is an implementation detail;
  it is not an object the user can vary, and neither reports how old the newest
  displayed sample is.
- **Robotics and multimodal loggers** (Rerun, Foxglove, RViz) require the
  producer to adopt their SDK or message format, and their QoS settings describe
  transport reliability and history depth, not display admission.
- **Dashboard stacks** (Grafana over a time-series database) place latency in the
  scrape and aggregation interval, where a sub-second display question is not
  expressible.
- **Domain instruments** (PAMGuard, Triton, BrainFlow/OpenBCI) report acquisition
  overruns, but their output is a detection or a recording, not a transport and
  display contract that can be re-instantiated on another domain's data.
- **Stream-processing benchmarks** (Flink/Storm harnesses, Yahoo! Streaming
  Benchmark, NEXMark) measure the processing path. They do not measure the
  freshness of the frame a human is looking at.

Each of these is better than this software at what it does; the claim here is
not speed or rendering quality. The gap is narrower: we did not find a tool in
which the buffer admission policy is an independent variable, discards are
attributed per pipeline stage, and staleness is defined at frame visibility —
while remaining domain-agnostic through a single-function adapter.

## 3. What the software is

StreamViz is a small, dependency-light testbed built around that gap. A UDP
receiver thread, a parser thread and a display consumer are connected by bounded
FIFOs; every payload carries a source timestamp, so each packet's age can be
followed from arrival to the moment its frame is folded and rendered. The
buffer's behaviour on overflow is a constructor argument with four values
(`drop_oldest`, `drop_newest`, `block`, `unbounded`), and each policy attributes
its discards by stage and records the age of what it discarded.

Three properties make the resulting numbers usable by someone else:

1. **A four-stage conservation contract.** Every run accounts for
   `sent → received → parsed → displayed`, with `udp_lost`,
   `dropped_malformed`, `dropped_at_shutdown` and `fifo_dropped` separated. A run
   whose chain does not close is reported as broken rather than as a result.
   This is what makes "we discarded 83% of the packets" a statement about a
   specific stage rather than a slogan.
2. **Staleness defined at visibility.** The timestamp is taken when the state
   fold completes, not when it begins, because a frame is only visible once
   folded and the fold cost grows with the batch size. Stamping on arrival
   credits a large backlog with latency it never delivers — in an earlier build
   of this code it made an unbounded buffer appear free.
3. **Domain-agnostic ingestion through one function.** A dataset is a
   `DatasetSpec` plus a loader that returns samples, a sampling rate, channel
   names, units and provenance. The transport, the buffer, the metrics and the
   GUI know nothing about the domain. Two published recordings with nothing in
   common — a 360 Hz two-lead ECG (MIT-BIH record 100) and a 4 kHz
   gravitational-wave strain series (GW150914) — run through the same code path
   and produce the same trade-off ordering (§4). `third_party_adapter_template.py`
   makes the extension claim falsifiable: it is a runnable loader plus a
   `--check` that validates a new adapter against the same contract the built-in
   ones satisfy.

The interactive dashboard is an illustrative example, not the contribution: it
subscribes to the same `ViewState` as the headless consumer and exposes the
policy selector, so the effect measured in the ablation can be seen directly
(Fig. 4). Reporting it as the point of the software would misplace the claim.

## 4. Statement of need

Researchers and engineers who build real-time acquisition front-ends repeatedly
re-implement the same experiment: choose a buffer behaviour, observe that the
display lags under load, and decide — usually by intuition — whether to drop
data, accept delay, or buy memory. The decision is made per project, and the
evidence for it is rarely written down in a form the next project can reuse.

What is missing is not another viewer but an instrument: something that takes a
recording or a live stream, imposes a controlled overload, and reports the
latency–freshness–integrity trade-off with enough structure that two policies
can be compared and the comparison repeated elsewhere. StreamViz is that
instrument, sized deliberately small so that a group can adopt it, replace the
adapter, and obtain their own curve without rebuilding the measurement
machinery.

## 5. Scope and honest limits

The software is exercised as an **offline replay workload**: published
recordings are played over UDP on the loopback interface of a single host, with
the sender in a separate process. No claim is made about wide-area links,
congestion, or acquisition hardware. Absolute latencies are properties of one
machine; the transferable result is the ordering of the policies and the shape
of the curves, which is the same in both domains. The acoustic burst/outage
scenario uses synthetic payloads because the field recordings behind it are
access-restricted; every report from it carries `data_status: "synthetic"`.

Two further limits are stated here rather than discovered by a reviewer. The
software is not a novel scheduling algorithm: its threading structure descends
from prior work, including a patented scheme by one of the authors, disclosed in
the competing-interests statement. And generality is demonstrated by two
domains, not by adoption: neither dataset was contributed by an external group,
and no third party has yet used the software in their own study. The adapter
template exists to lower that barrier, not to claim it has been crossed.

## 6. Contributions

1. A reusable testbed in which the buffer admission policy is the independent
   variable, with per-stage discard attribution and a four-stage conservation
   contract that fails loudly when it does not close.
2. A staleness metric defined at frame visibility, shown to separate policies
   that discard identical numbers of packets (4.9× at the 80 ms budget) and to
   expose back-pressure as a policy that discards data already 2.2 s old.
3. Cross-domain evidence that the trade-off ordering is a property of the
   policy, not of the signal: two unrelated recordings, same ordering, and a
   between-domain difference of ≤2.5 ms for the two drop policies at every
   budget (the unbounded policy diverges at 80 ms, §4.3).
4. A one-function adapter contract with a runnable template and a validator, so
   the generality claim can be tested by someone else rather than believed.
