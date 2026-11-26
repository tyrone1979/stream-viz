# StreamViz: an instrumented testbed for measuring latency–freshness trade-offs in bounded-buffer stream visualisation

**Fujin Huang** ^a, **Lei Zhao** ^b,\*

^a Dalian Scientific Test and Control Technology Institute, Dalian, China
^b Research Institute, Dalian Neusoft University of Information, Dalian, China

\* Corresponding author.

---

## Abstract

Every real-time acquisition front-end eventually faces the same question: the display cannot keep up, so what gets thrown away? The answer is usually implicit — a queue implementation, a toolkit default, an accident of how the consumer loop was written — and almost never measured. StreamViz makes that decision an experimental variable. A UDP receiver, a parser and a display consumer are joined by bounded FIFOs whose overflow behaviour is a constructor argument with four values (`drop_oldest`, `drop_newest`, `block`, `unbounded`), and every run accounts for `sent → received → parsed → displayed`, failing loudly when the chain does not close. Staleness is defined at frame visibility rather than at packet arrival. On two unrelated open recordings, two policies that discard an identical 83 % of display-bound packets differ by 4.9× in the age of what remains on screen, and back-pressure discards data that is already 2.2 s old. A downstream outlier consumer inherits the same penalty: the identical detector raises its alarm 18 ms after the event under drop-oldest and 2.5 s under block.

**Keywords:** real-time visualisation; bounded buffer; latency; data freshness; measurement instrument; reproducible research software

## Highlights

1. The display buffer's admission policy is exposed as one experimental variable.
2. Discards are attributed per stage under a sent-to-displayed conservation check.
3. Staleness is measured at frame visibility, not at packet arrival.
4. Two unrelated recordings give the same policy ordering, within 2.5 ms.
5. A downstream detector's alarm delay is set by the policy: 18 ms vs 2.5 s.

---

## 1. Motivation and significance

A real-time acquisition chain has two ends that run at different speeds. The producer is paced by physics or by a link; the display consumer is paced by how long it takes to draw a frame. Whenever the second is slower than the first, the buffer between them fills, and something must be discarded. That decision is unavoidable, but it is almost always made implicitly, and it is almost never measured.

It matters because the four reasonable answers to "the buffer is full" are not equivalent. Discarding the oldest entry keeps the display current at the cost of gaps. Refusing the newest entry keeps the sequence continuous while the display falls steadily behind. Blocking the producer preserves every sample while pushing the delay back into the acquisition path. Growing the buffer preserves everything and moves the cost into memory and per-frame work.

These are not stylistic preferences. At 8 Mbit/s through an 8-frame FIFO, the first two policies discard an identical 1252 of 1500 display-bound packets — 83 % either way — and still differ by a factor of 4.9 in the age of what remains on screen (20.0 ms against 97.0 ms; §3.1). A report that quotes only "packets dropped" cannot tell them apart, because the number that matters to an operator is not how much was lost but how old what they are looking at is.

The measurement that separates them is not transport latency. In every run reported here the transport and parse stages are not the bottleneck: ingest p95 is ≈2 ms and `received = parsed = sent`. Staleness — *the age of the newest sample in a frame, at the moment the frame becomes visible* — reaches 2.2 s on those same runs. A pipeline can therefore deliver every packet on time and still show the operator data from two seconds ago. Transport-level metrics are blind to this by construction, because the loss happens after them.

Real-time display is a crowded space and a reviewer is right to ask why not use what exists. The tools fall into families that each solve a different problem (capabilities checked against documentation in November 2026):

- **Desktop stream plotters** — PlotJuggler [4], glScopeClient [5] — optimise interactive inspection of live numeric streams. Their buffer is an implementation detail; it is not an object the user can vary, and neither reports how old the newest displayed sample is.
- **Robotics and multimodal loggers** — Rerun [6], Foxglove [7], RViz [8] — require the producer to adopt their SDK or message format, and their QoS settings describe transport reliability and history depth, not display admission.
- **Dashboard stacks** — Grafana [9] over a time-series database — place latency in the scrape and aggregation interval, where a sub-second display question is not expressible.
- **Domain instruments** — PAMGuard [10], Triton [11], BrainFlow/OpenBCI [12, 13] — report acquisition overruns, but their output is a detection or a recording, not a transport and display contract that can be re-instantiated on another domain's data.
- **Stream-processing benchmarks** — Flink and Storm harnesses [14], the Yahoo! Streaming Benchmark [15], NEXMark [16] — measure the processing path. They do not measure the freshness of the frame a human is looking at.

Each of these is better than this software at what it does; no claim of speed or rendering quality is made. The gap is narrower: we did not find a tool in which the buffer admission policy is an independent variable, discards are attributed per pipeline stage, and staleness is defined at frame visibility — while remaining domain-agnostic through a single-function adapter.

Researchers who build real-time acquisition front-ends repeatedly re-implement the same experiment: choose a buffer behaviour, observe that the display lags under load, and decide — usually by intuition — whether to drop data, accept delay, or buy memory. The decision is made per project and the evidence is rarely written down in a form the next project can reuse. What is missing is not another viewer but an instrument: something that takes a recording or a live stream, imposes a controlled overload, and reports the latency–freshness–integrity trade-off with enough structure that two policies can be compared and the comparison repeated elsewhere.

---

## 2. Software description

### 2.1 Architecture

StreamViz is a small, dependency-light pipeline (Python 3.10+, NumPy, Matplotlib for offline figures) built around that gap. Fig. 1 shows the layout: a UDP receiver thread, a parser thread and a display consumer are connected by two bounded FIFOs; every payload carries a source timestamp, so each packet's age can be followed from arrival to the moment its frame is folded and rendered. The sender is deliberately a **separate OS process**, representing an external acquisition device — an in-process sender competes with the receiver, parser and display threads for the global interpreter lock and caps the wire rate far below the pipeline's real capacity.

The display consumer ticks at a fixed period rather than spinning on a "data ready" signal, and that period is at least as long as the work it actually did. Both choices are corrections of measurement artefacts rather than stylistic ones, and §3.4 explains what they cost when left out.

The interactive dashboard is an illustrative example, not the contribution: it subscribes to the same `ViewState` object as the headless consumer and exposes the policy selector, so the effect measured in the ablation can be seen directly (Fig. 4). Reporting it as the point of the software would misplace the claim.

### 2.2 The buffer policy as an independent variable

The overflow behaviour is a constructor argument with four values:

- `drop_oldest` evicts the head of the FIFO;
- `drop_newest` refuses admission to the arriving item;
- `block` applies back-pressure to the parser with a finite budget, so that shutdown cannot deadlock;
- `unbounded` grows without limit under a hard cap.

Each policy records the number of items it discarded **and the age of those items at the moment of discard**. The second number is what turns "we dropped 83 %" into a statement about *which* 83 %: drop-oldest discards packets that are 29–30 ms old, drop-newest discards packets that are 15 ms old, and block discards packets that are already 2218 ms old (§3.2).

The same policy object is applied to both FIFOs, and the GUI exposes it as a live control. Switching it while the stream runs — same load, same buffer size, different answer to "what does the operator see" — is the shortest demonstration of what the software is for.

### 2.3 A measurement contract that fails loudly

Three properties make the resulting numbers usable by someone else.

**Four-stage conservation.** Every run accounts for `sent → received → parsed → displayed`, with `udp_lost`, `dropped_malformed`, `dropped_at_shutdown` and `fifo_dropped` separated by reason. A run whose chain does not close is reported as broken rather than as a result. This is what makes "we discarded 83 % of the packets" a statement about a specific stage rather than a slogan, and it is the part a third party cannot accidentally bypass: the harness asserts the chain for every cell.

**Staleness at visibility.** The timestamp is taken when the state fold *completes*, not when it begins, because a frame is only visible once folded and the fold cost grows with the batch size. Stamping on arrival credits a large backlog with latency it never delivers — in an earlier build of this code it made an unbounded buffer appear free. Fold cost is ≈0.2 ms per packet, so a 48-packet backlog costs ~10 ms that an arrival-time stamp would have hidden.

**Staleness reported separately from mean packet age.** Only staleness answers the operational question — *how far behind live is what I am looking at* — and the two diverge in exactly the regime the software targets.

### 2.4 Extending to a new domain

The pipeline never learns which scientific domain produced the samples. It only sees three generic payload types (`SPECTRUM`, `WAVEFORM`, `AUDIO`). A dataset is a `DatasetSpec` plus one loader function returning a `RealRecord`: a `(n_samples, n_channels)` float32 array plus verifiable provenance — licence, DOI, citation, SHA-256 of every input file, physical units and preprocessing.

Adding a third domain therefore requires one loader and one registry entry; the transport, buffers, metrics, GUI and harness do not change. The GUI dropdown, the CLI `--dataset` flag, the download tool and the figure captions all read the registry, so they stay in sync automatically.

`third_party_adapter_template.py` makes the extension claim falsifiable rather than rhetorical. It is a runnable loader for a two-column text recording plus a JSON sidecar, a fully commented `DatasetSpec`, and a `--check` mode that validates a new adapter against the same contract the built-in ones satisfy: 2-D float32, finite, display-scaled to `|x| ≤ 1.5`, matching channel names, positive spectral reference, non-empty checksums, and non-blank licence, DOI and citation fields. The check is structural, not physical — it cannot tell whether the numbers are correct, which is why an adapter with a blank DOI is rejected rather than warned about.

---

## 3. Illustrative examples

Two published recordings are replayed offline over the same UDP transport. Neither is generated:

- `mitdb` — MIT-BIH Arrhythmia Database record 100 (PhysioNet) [1]: 30.09 min, 360 Hz × 2 leads (MLII, V5), ODC-By 1.0, DOI 10.13026/C2F305;
- `gwosc` — GW150914 strain, 4 kHz R1, 32 s, two detectors (H1, L1) [2], CC BY 4.0, DOI 10.7935/82H3-HH23.

Files are SHA-256-verified before every run and the digests are written into the report. Every payload is derived from recorded samples: `WAVEFORM` is 256 consecutive samples, `SPECTRUM` the magnitude of a Hann-windowed, DC-removed FFT of a 512-sample window, and `AUDIO` an *audification* of the recorded samples themselves, time-compressed to 16 kHz — not a separate recording and not a tone.

Each run injects exactly 3000 datagrams, of which 1500 are display-bound and 1500 are audio payloads the parser archives. Fixing the datagram count rather than the wall-clock duration is deliberate: duration-based pacing made the injected load vary by a factor of 2.5 between policies, which silently turned a controlled comparison into a comparison of five different experiments.

The consumer is deliberately over-subscribed: an 8-frame FIFO and an injected per-tick render cost of 20, 40 or 80 ms. The render cost is the independent variable because it is the quantity a real front-end actually controls (pixels per frame, decimation, image size) and because it sets the consumer's drain rate. At the default capacity of 64 and a 30 Hz tick the buffer never fills at any rate this sender reaches, so the policy would be dormant; the ablation has to create the regime in which the policy is load-bearing.

### 3.1 Same number of discards, very different lateness

At 8 Mbit/s and an 80 ms budget, `drop_oldest` and `drop_newest` discard an identical 1252 of 1500 display-bound packets in both domains (Table 1). The age of what remains on screen differs by a factor of 4.9: 20.0 ms against 97.0 ms for the ECG, 19.5 ms against 94.5 ms for the strain.

Discard count is therefore not a quality metric for a display pipeline. Two policies can be equally lossy and differ by an order of magnitude in what the operator actually sees. The mechanism is visible in the discarded-age column: drop-oldest spends its loss on the stalest data available, drop-newest spends it on the freshest and then displays the residue.

Across the three budgets, `drop_oldest` holds staleness at 19–21 ms in both domains while `drop_newest` tracks the budget almost exactly (35 → 51 → 97 ms for ECG; 35 → 50 → 94.5 ms for strain; Fig. 2). The practical reading is that the choice of policy and the choice of render budget answer different questions: the budget decides *how much* must be discarded, the policy decides *whether what remains is current*.

### 3.2 What back-pressure actually buys

`block` is the clearest negative result. At the 80 ms budget it discards almost as much as `drop_oldest` (1236 against 1252) while staleness reaches 2217 ms — and the packets it discards are themselves 2217 ms old (Fig. 3a). Back-pressure does not preserve data here; it defers the discard until the data is useless, which is strictly worse than discarding it on arrival.

`unbounded` discards nothing, and at 20 ms budgets its staleness (20.0 / 20.5 ms) is indistinguishable from `drop_oldest`. The cost appears elsewhere: packets folded per frame rise from 16.3 to 48.4 as the budget grows, because the consumer must process the entire accumulated backlog in one tick (Fig. 3b). On the strain data at 80 ms the cell also becomes unstable (98.8 ms, range 54.5–129.7) as the feedback loop — a larger backlog makes each fold slower, which grows the backlog — begins to bite. An unbounded buffer is not a policy that avoids the trade-off; it relocates it into memory and per-frame work.

### 3.3 A burst and outage deployment profile

A field deployment of a multi-sensor acoustic array is the opposite of a steady benchmark load: long quiet stretches, short broadband bursts when a transient crosses the array, and outages when a sensor or a link drops. That is exactly where the admission policy decides what an operator sees, and where an audible channel matters as much as the four views.

The recordings that would make a faithful replay possible are **access-restricted and cannot be redistributed**, so the repository ships no field data for this scenario. Instead `src/scenarios.py` generates a load profile and a signal shape that exercise the same regimes — narrowband lines per sensor, impulsive transients, a noise floor, a burst gain and recurrent outages — from a seeded generator. Every report from it carries `workload.data_status: "synthetic"` and the provenance string, so a number produced this way cannot be mistaken for a field measurement. It is not a model of any particular sensor, array geometry or propagation environment, and it must not be cited as measured data.

The scenario reproduces the same ordering under a load profile that no steady-rate benchmark reaches (Table 2, Fig. 5): `unbounded` 24.0 ms, `drop_oldest` 33.0 ms, `drop_newest` 70.0 ms, `block` 7494.7 ms. Under bursts, drop-newest discards *more* than drop-oldest (4459 against 4270) and still shows data 2.1× older, and block exceeds the burst duration itself — 7.5 s of staleness for a 0.9 s burst. That is the operational form of the mechanism in §3.2: once the queue is longer than the burst, recovery takes longer than the event.

### 3.4 A downstream consumer inherits the policy

The pipeline supports consumers other than a renderer, and the most useful question one can ask of that interface is what an *analysis* consumer loses when the display pipeline is configured badly. We implemented one such consumer — a deterministic, streaming outlier detector that flags abnormal beats — and measured both its accuracy and its alert delay.

**Detector.** Each observation is one frame of raw samples, exactly what a `WAVEFORM` payload carries. The detector locates QRS complexes with an energy-derivative method [3] (differentiate, square, integrate over ~120 ms, peak-pick with a 250 ms refractory period), measures the RR interval against a robust running median and the QRS width at 15 % of the local peak, and scores a beat as `prematurity × (1 + width_excess)`. A frame is flagged when any beat in it exceeds the threshold. There are no learned parameters: the threshold is `1 − 0.80`, i.e. an RR interval 20 % below the running median, which is the lower bound of the conventional ectopic-beat rule. The operating point is therefore stated before any label is read, and no value was tuned on the labels. The precision–recall curve is reported alongside it (average precision 0.44) so that a reader can see what tuning would have bought.

**Accuracy.** On MIT-BIH record 100 — 2273 expert-annotated beats, of which 34 are abnormal (33 atrial premature, 1 ventricular) — the detector reaches frame-level precision 0.63, recall 0.82 and F1 0.71 (Table 3). QRS localisation recall is 0.84 at a 150 ms tolerance. The recording is not uniform: in its last ~280 s the signal degrades, the QRS detector emits 366 spurious complexes, and frame-level F1 drops to 0.33. We report both segments rather than the average, because the degradation is a property of the recording and averaging it away would misrepresent where the errors come from.

**Alert delay.** The same detector was then run as a downstream consumer of a live UDP replay at 8 Mbit/s, 8-frame FIFO, 40 ms budget, under two policies. The measured quantity is the age, at the moment the flag is raised, of the sample that triggered it.

| Policy | Alerts | Alert delay p50 (ms) | Alert delay p95 (ms) | Detection work p50 (ms) |
|---|---|---|---|---|
| `drop_oldest` | 18–23 | 18 | 41–44 | 1.3–1.8 |
| `block` | 18–19 | 2527 | 4770–4879 | 1.3–2.2 |

Detection costs about 1.7 ms per frame. The remaining factor of ~140 is the admission policy (Fig. 6b). Under drop-oldest the operator can be told within one frame of the event; under block the same detector reports an event that is already 2.5 s old, and a two-second-old alarm is a record, not an alarm.

This is the reason the module is included, and it is worth being explicit that it is *not* offered as a contribution to arrhythmia detection. The detector is deliberately simple, its F1 on this record is unremarkable, and a specialised algorithm would do better. What it demonstrates is a property of the software: a downstream consumer bolted onto this pipeline inherits the freshness of the stream the policy produces, and the framework can measure that inheritance rather than assert it.

### 3.5 The observer can dominate what it measures

An earlier build reported an end-to-end p95 of about 60 ms with the dashboard closed and 1566–3017 ms with a browser polling at 8 Hz. Two mechanisms were responsible, both measurement artefacts rather than pipeline behaviour: browser polling competed with the consumer for the interpreter lock, and the consumer re-checked a continuously-set ready signal without blocking, starving the parser. Both are now designed out — `/api/state` answers from a 50 ms cache, view snapshots are cached by version, and consumers tick at a fixed period.

We report this because it is the failure mode most likely to be reproduced by anyone measuring a display pipeline: the instrument saturates before the system it measures does. All numbers in Tables 1–3 come from the headless consumer, not from the GUI.

---

## 4. Impact

### 4.1 Who the software is for

Three groups, in descending order of how much work they have to do to adopt it.

**Groups building a real-time acquisition front-end** who need to choose a buffer behaviour and want evidence rather than intuition. They supply one loader for their own data — the template makes this a single function — and obtain the same curves on their own signal, with the conservation chain already asserting that nothing vanished unaccounted.

**Teams comparing display strategies across a project boundary.** The reusable artefact is not our two datasets but the measurement contract around them: four stages, per-stage discard attribution, staleness at visibility. A team that adopts the contract can compare a June prototype with a December product, which is difficult when each has its own ad-hoc latency definition.

**Teaching and review.** The GUI exposes the policy as a control, so the 40× difference between two policies is visible in a live interface in two commands (`tools/capture_gui.py --policy …`), which is a faster route to the concept than a derivation.

### 4.2 What currently counts as evidence, and what does not

We state this plainly because the alternative — implying adoption that has not happened — is the fastest way to lose a reviewer's trust.

What the software currently demonstrates is **capability**: two unrelated open recordings, 36 ablation cells plus 12 scenario runs, every conservation chain closed, the same policy ordering in both domains, and a between-domain difference of ≤2.5 ms for the two drop policies at every budget. The adapter template is runnable and its validator rejects a blank DOI. That is a demonstration that the interface generalises, not evidence that anyone has used it.

What would count as adoption evidence, in ascending order of strength: an external group reporting that they ran the harness on their own data (a reproducible issue with a JSON report is sufficient); a study in which a non-author used the results to make a design decision; and a publication by an independent group that cites a measurement produced with it. None of these exists yet. The repository carries an adapter template, a `--check` mode, a documented JSON schema and a one-command reproduction of every published table specifically to lower the cost of the first one.

We would rather submit with this gap stated than with it papered over.

---

## 5. Conclusions

The contribution of StreamViz is not a scheduler and not a renderer. It is the apparatus that makes a routinely implicit decision measurable: which admission policy a bounded display buffer uses, what that policy costs in freshness, and how the answer differs between signals that have nothing in common.

Three results follow from using it. Discard count is not a quality metric — two policies discarding an identical 83 % differ by 4.9× in the age of what is displayed. Back-pressure is not a conservative choice — it discards data that is already 2.2 s old. And a zero-loss buffer is not free — it pays in per-frame work that grows with the backlog, and becomes unstable when the fold cost itself grows with the backlog. A downstream analysis consumer inherits all of this: the same detector raises an 18 ms alarm under drop-oldest and a 2.5 s one under block.

The software is deliberately small. Adding a domain costs one loader function; the measurement contract, the conservation chain and the policy comparison come for free. That is the property we want other groups to test.

---

## 6. Limitations

1. **Single host, loopback transport.** Absolute latencies are properties of one machine; only the ordering and the shape of the curves are claimed to transfer. `received/sent = 1.000` here means "no loss was detected under these conditions", not "UDP does not lose packets".
2. **Render cost is injected, not measured from a real renderer.** It models the consumer's service time; it is not a measurement of GPU or browser painting.
3. **Three repeats.** Ranges are reported precisely because three runs cannot estimate a tail; cells whose range spans a factor of two should be read as "unstable", not as a point estimate.
4. **The acoustic scenario is synthetic.** It stands in for a deployment whose recordings are access-restricted; it exercises the load profile, not a sensor.
5. **Two domains prove generality of the interface, not adoption.** Neither dataset was contributed by an external group, and neither was collected for this purpose.
6. **The outlier consumer is an example, not a detector contribution.** It is deterministic and its accuracy on the recorded arrhythmias is modest; a specialised algorithm would outperform it. Its role is to show what a second consumer inherits from the policy.
7. **Generality is argued from two domains.** A third adapter would test it further, and the template exists so that test can be run by someone else.

---

## Declaration of competing interest

The authors declare that they have no known competing financial interests or personal relationships that could have appeared to influence the work reported in this paper.

## CRediT authorship contribution statement

**Fujin Huang:** Conceptualization, Methodology, Software, Validation, Investigation, Writing – original draft. **Lei Zhao:** Supervision, Project administration, Writing – review & editing.

## Acknowledgements

This research has made use of data obtained from the Gravitational Wave Open Science Center (gwosc.org), a service of the LIGO Scientific Collaboration, the Virgo Collaboration and KAGRA. The ECG workload is MIT-BIH Arrhythmia Database record 100, redistributed by PhysioNet under ODC-By 1.0.

## Data availability

The software, the archived measurement outputs and the dataset download and verification tooling are available at <https://github.com/tyrone1979/stream-viz> (tag `v1.0.0`, MIT licence). The two recordings used as workloads are not redistributed: MIT-BIH record 100 is available from PhysioNet under ODC-By 1.0 (DOI 10.13026/C2F305) and the GW150914 strain series from GWOSC under CC BY 4.0 (DOI 10.7935/82H3-HH23). `tools/fetch_dataset.py` downloads both and checks them against recorded SHA-256 digests before any run, so the exact bytes behind every reported number can be reproduced. The burst/outage scenario uses synthetic payloads generated by the code; the field recordings it stands in for are access-restricted and are not redistributed or reconstructed.

---

## Tables

**Table 1.** Overflow-policy ablation, 8 Mbit/s, 8-frame FIFO, 3000 datagrams per run (1500 display-bound), median of 3 runs [observed range]. Staleness is the age of the newest packet in a frame at frame visibility.

| Policy | Render budget (ms) | ECG staleness p95 (ms) | Strain staleness p95 (ms) | Display-bound discarded | Discarded-age p95 (ms) | Packets per frame |
|---|---|---|---|---|---|---|
| `drop_oldest` | 20 | 21.0 [20.0, 22.0] | 19.0 [18.0, 19.0] | 772 / 762 | 30.0 / 29.0 | 8.0 |
| `drop_oldest` | 40 | 20.0 [20.0, 21.0] | 19.0 [19.0, 19.0] | 1008 / 1004 | 30.0 / 29.0 | 8.0 |
| `drop_oldest` | 80 | 20.0 [20.0, 20.0] | 19.5 [19.0, 19.5] | 1252 / 1252 | 30.0 / 29.4 | 8.0 |
| `drop_newest` | 20 | 35.0 [35.0, 36.0] | 35.0 [34.0, 35.0] | 770 / 758 | 15.0 / 15.0 | 8.0 |
| `drop_newest` | 40 | 51.0 [49.0, 52.0] | 50.0 [50.0, 50.0] | 1012 / 1004 | 15.0 / 15.0 | 8.0 |
| `drop_newest` | 80 | 97.0 [96.5, 97.5] | 94.5 [94.0, 95.0] | 1252 / 1252 | 15.0 / 15.0 | 8.0 |
| `block` | 20 | 1374.8 [1368.2, 1377.4] | 1371.6 [1355.8, 1383.8] | 748 / 740 | 1362.8 / 1359.7 | 8.0 |
| `block` | 40 | 1791.0 [1781.0, 1802.0] | 1787.0 [1781.0, 1816.6] | 996 / 996 | 1790.8 / 1790.8 | 8.0 |
| `block` | 80 | 2217.0 [2211.3, 2222.5] | 2213.0 [2171.3, 2221.5] | 1236 / 1236 | 2217.5 / 2208.8 | 8.0 |
| `unbounded` | 20 | 20.0 [20.0, 20.0] | 20.5 [20.0, 21.4] | 0 / 0 | — | 16.3 / 16.5 |
| `unbounded` | 40 | 21.0 [20.0, 22.0] | 23.0 [21.0, 95.4] | 0 / 0 | — | 24.6 / 24.6 |
| `unbounded` | 80 | 27.0 [26.0, 35.5] | 98.8 [54.5, 129.7] | 0 / 0 | — | 48.4 / 42.9 |

All 24 runs: `sent = 3000`, `received = parsed = 3000`, `sequence_gaps = 0`, conservation chain closed. Ingest p95 ≈ 2 ms throughout, i.e. the transport and parse stages are not the bottleneck under test.

**Table 2.** Burst/outage multi-sensor acoustic scenario (synthetic payloads), 6 channels, 3 Mbit/s base, ×3 burst for 0.9 s every 3 s, 0.4 s outages, 16-frame FIFO, 20 Hz, 12 s, median of 3. All 12 runs closed their conservation chain.

| Policy | Staleness p95 (ms) | Staleness max (ms) | Frame discards | Packets per frame |
|---|---|---|---|---|
| `drop_oldest` | 33.0 [27.0, 40.0] | 60.0 | 4270 | 15.8 |
| `drop_newest` | 70.0 [68.0, 77.0] | 74.0 | 4459 | 15.9 |
| `block` | 7494.7 [6956.2, 7513.1] | 7724.0 | 4004 | 16.0 |
| `unbounded` | 24.0 [23.0, 25.0] | 55.0 | 0 | 42.6 |

**Table 3.** Downstream outlier consumer on MIT-BIH record 100. Upper block: frame-level detection quality (1024-sample windows, one per frame), split by signal quality. Lower block: alert delay measured on a live UDP replay, 8 Mbit/s, 8-frame FIFO, 40 ms budget, median of 3 runs.

| Segment | Frames | Abnormal frames | Precision | Recall | F1 |
|---|---|---|---|---|---|
| Whole record | 634 | 33 | 0.63 | 0.82 | 0.71 |
| Clean head (first 25 min) | 535 | 26 | 0.75 | 0.92 | 0.83 |
| Degraded tail (last 5 min) | 99 | 7 | 0.27 | 0.43 | 0.33 |

Average precision 0.44; QRS localisation recall 0.84 at 150 ms tolerance. Detection cost is 0.5 ms per frame offline and 1.3–2.2 ms inside the live pipeline, where the window arrives through the socket path.

| Policy | Alerts per run | Alert delay p50 (ms) | Alert delay p95 (ms) |
|---|---|---|---|
| `drop_oldest` | 18–23 | 18 | 41–44 |
| `block` | 18–19 | 2527 | 4770–4879 |

---

## Figure captions

**Fig. 1.** The pipeline. The overflow policy is the only experimental variable, and it acts on exactly one edge — the frame FIFO between the parser and the consumers. The dashed line beneath spans the four stages the conservation chain accounts for; a run whose chain does not close is reported as broken. Staleness is stamped after the view fold completes, not at packet arrival.

**Fig. 2.** Staleness p95 at frame visibility against the injected render budget, at 8 Mbit/s with an 8-frame display FIFO. Error bars are the observed range over three runs. `drop_oldest` is flat across budgets; `drop_newest` tracks the budget; `block` is two orders of magnitude above both at every budget. The y-axis is logarithmic because the effect spans three decades. Workload: MIT-BIH record 100 (DOI 10.13026/C2F305) and GW150914 strain (DOI 10.7935/82H3-HH23), offline replay; strain panel acknowledgement: *This research has made use of data obtained from the Gravitational Wave Open Science Center (gwosc.org), a service of the LIGO Scientific Collaboration, the Virgo Collaboration and KAGRA.*

**Fig. 3.** What each policy pays, at the 80 ms budget. (a) Age of the discarded packets against staleness; both axes are "how old is the data", so points on the dashed line discard data as old as what they keep. `block` sits on it: it discards 1.2k packets that are already 2.2 s old. Filled markers: ECG; crosses: GW strain. (b) Packets folded per frame: the zero-loss policy processes three times the work of the others, and the cost grows with the budget. Same DOIs as Fig. 2.

**Fig. 4.** The dashboard during identical overload (8 Mbit/s, 8-frame FIFO, `--capacity 8`), with the full-buffer policy as the only changed input: (a) `drop_oldest`, frame staleness p95 = 143.8 ms, 2111 FIFO drops; (b) `block`, frame staleness p95 = 5748.9 ms, 0 FIFO drops. The same order-of-magnitude difference the ablation measures is visible in the interface, which is the point of exposing the policy as a control. Reproduce with `tools/capture_gui.py --policy …` — one command per panel. Workload: MIT-BIH record 100 (DOI 10.13026/C2F305). Read as an illustration, not a measurement: a headless browser and a screenshot share the host with the consumer.

**Fig. 5.** Burst/outage scenario: a 0.9 s broadband burst every 3 s with a 0.4 s link outage. Markers: p50 (circle), p95 (square), max (dash). `block` reaches 7.5 s of staleness — longer than the burst — while discarding nearly as much as `drop_oldest`. Payloads are synthetic (`data_status: "synthetic"` in the report); they exercise the load profile, not a sensor.

**Fig. 6.** A downstream outlier consumer. (a) Frame-level precision, recall and F1 for a fixed rule (no tuned threshold; average precision 0.44), split into the clean head and the degraded tail of MIT-BIH record 100 — averaging the two would hide where the errors come from. (b) Alert delay at the moment the flag is raised, one marker per run, on a live 8 Mbit/s replay under two admission policies. Detection work is the dotted line at ~1.7 ms; everything above it is the buffer policy. Same DOI as Fig. 2.

---

## Appendix A. Required metadata

**Table A1.** Code metadata.

| Nr. | Code metadata description | Metadata |
|---|---|---|
| C1 | Current code version | v1.0.0 |
| C2 | Permanent link to code/repository used for this code version | https://github.com/tyrone1979/stream-viz/tree/v1.0.0 |
| C3 | Permanent link to reproducible capsule | — (no capsule; `measurements/*.json` are the archived artefacts) |
| C4 | Legal code licence | MIT |
| C5 | Code versioning system used | git |
| C6 | Software code languages, tools and services used | Python 3.10+, NumPy, Matplotlib |
| C7 | Compilation requirements, operating environments and dependencies | No compilation; Linux/macOS/Windows; `pip install -r requirements.txt` |
| C8 | Link to developer documentation/manual | https://github.com/tyrone1979/stream-viz/blob/v1.0.0/README.md |
| C9 | Support email for questions | (corresponding author) |

**Table A2.** Software metadata.

| Nr. | Software metadata description | Metadata |
|---|---|---|
| S1 | Current software version | v1.0.0 |
| S2 | Permanent link to executables of this version | https://github.com/tyrone1979/stream-viz/tree/v1.0.0 (source distribution; no binary) |
| S3 | Legal software licence | MIT |
| S4 | Computing platforms/operating systems | Any platform with CPython 3.10+ |
| S5 | Installation requirements and dependencies | NumPy ≥ 1.24; Matplotlib ≥ 3.7 for offline figures |
| S6 | Link to user manual | https://github.com/tyrone1979/stream-viz/blob/v1.0.0/README.md |
| S7 | Support email for questions | (corresponding author) |

---

## References

[1] G. B. Moody, R. G. Mark, The impact of the MIT-BIH Arrhythmia Database, IEEE Engineering in Medicine and Biology Magazine 20 (3) (2001) 45–50. doi:10.13026/C2F305.

[2] R. Abbott, et al., Open data from the first and second observing runs of Advanced LIGO and Advanced Virgo, SoftwareX 13 (2021) 100658. doi:10.1016/j.softx.2021.100658.

[3] J. Pan, W. J. Tompkins, A QRS detection algorithm, IEEE Transactions on Biomedical Engineering BME-32 (3) (1985) 230–236. doi:10.1109/TBME.1985.325532.

[4] D. Faconti, PlotJuggler: fast visualization and analysis of time series data, [Software] (2026). https://github.com/facontidavide/PlotJuggler

[5] glScopeClient — an oscilloscope for the network age, [Software] (2026). https://github.com/glscopeclient/scope

[6] Rerun — visualise streams of multimodal data, [Software] (2026). https://rerun.io

[7] Foxglove — observability for robotics, [Software] (2026). https://foxglove.dev

[8] ROS RViz — 3D visualisation for the Robot Operating System, [Software] (2026). https://wiki.ros.org/rviz

[9] Grafana — open source analytics and monitoring, [Software] (2026). https://grafana.com

[10] D. Gillespie, et al., PAMGUARD: semiautomated, open source software for real-time acoustic detection and localisation of cetaceans, [Software] (2026). https://www.pamguard.org

[11] Triton — passive acoustic monitoring software, Scripps Whale Acoustic Lab, [Software] (2026). https://canyonscallop.ucsd.edu/triton

[12] BrainFlow — a library to obtain, parse and analyze data from biosensors, [Software] (2026). https://brainflow.readthedocs.io

[13] OpenBCI — open-source biosensing hardware and software, [Software] (2026). https://openbci.com

[14] P. Carbone, A. Katsifodimos, S. Ewen, V. Markl, S. Haridi, A. Tzoumas, Apache Flink: stream and batch processing in a single engine, IEEE Data Engineering Bulletin 38 (4) (2015) 28–38.

[15] S. Chintapalli, et al., Benchmarking streaming computation engines: Storm, Flink and Spark Streaming, in: Proc. IEEE IPDPSW, 2016, pp. 1789–1792. doi:10.1109/IPDPSW.2016.138.

[16] P. A. Tucker, D. Maier, T. Sheard, L. Fegaras, Exploiting punctuation semantics in continuous data streams, IEEE Transactions on Knowledge and Data Engineering 15 (3) (2003) 555–568.
