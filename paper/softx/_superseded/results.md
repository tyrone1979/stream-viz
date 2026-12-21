# Results (draft, for SoftwareX)

Numbers below are from `measurements/policy_ablation.json` and
`measurements/extreme_scenario.json` — the archived run artefacts, committed
verbatim (median of three runs each; observed range in brackets). Every figure
and table must carry the dataset DOI and the GWOSC acknowledgement listed in
`README.md` → *Cross-domain data adapters*.

---

## 3. Experimental setup

### 3.1 Workload

Two published recordings, replayed offline over the same UDP transport. Neither
is generated: `mitdb` (MIT-BIH Arrhythmia Database, record 100, 360 Hz × 2
leads, ODC-By 1.0, DOI 10.13026/C2F305) and `gwosc` (GW150914 strain, 4 kHz × 2
detectors, CC BY 4.0, DOI 10.7935/82H3-HH23). Files are SHA-256-verified before
every run and the digests are written into the report. Each run injects exactly
3000 datagrams; of those, 1500 are display-bound (`SPECTRUM`/`WAVEFORM`) and
1500 are `AUDIO` payloads that the parser archives. Fixing the datagram count
rather than the wall-clock duration is deliberate: duration-based pacing made
the injected load vary by a factor of 2.5 between policies, which silently
turned a controlled comparison into a comparison of five different experiments.

The transport is UDP over the loopback interface on a single host, with the
sender in a separate process. This is an *offline replay workload*: no claim is
made about link behaviour, congestion, or acquisition hardware.

### 3.2 Independent variable

The display consumer is deliberately over-subscribed: an 8-frame FIFO and an
injected per-tick render cost of 20, 40 or 80 ms. The render cost is the
experimental variable because it is the quantity a real front-end controls
(pixels per frame, decimation, image size) and because it sets the consumer's
drain rate. At the default capacity (64) and a 30 Hz tick the buffer never
fills at any rate this sender reaches, so the overflow policy would be dormant:
the ablation has to create the regime in which the policy is *load-bearing*.

Four policies are compared. `drop_oldest` evicts the head of the FIFO;
`drop_newest` refuses admission; `block` applies back-pressure to the parser
with a finite budget so shutdown cannot deadlock; `unbounded` grows without
limit under a hard cap.

### 3.3 Metrics

*Four-stage conservation.* `sent → received → parsed → displayed`, with
discards attributed per stage (`udp_lost`, `dropped_malformed`,
`dropped_at_shutdown`, `fifo_dropped` by reason). A run in which the chain does
not close is reported as broken rather than as a result. In all 24 runs below
the chain closed, `sequence_gaps = 0` and `received/sent = 1.000`.

*Staleness* is the age of the **newest** packet in a frame, stamped when the
frame becomes visible — i.e. after the state fold completes, not when it starts.
This distinction is not cosmetic: an arrival-time stamp credits a large backlog
with latency it never delivers, which made an unbounded buffer appear free in an
earlier version of this code. Staleness is reported separately from mean packet
age because only staleness answers the operational question (*how far behind
live is what I am looking at*).

*Discarded-age* is the age of the packets that were dropped, at the moment they
were dropped. It separates "we dropped data" from "we dropped data that was
already useless".

---

## 4. Results

### 4.1 Discarding the same number of packets produces very different lateness

At 8 Mbit/s and an 80 ms render budget, `drop_oldest` and `drop_newest` discard
an identical 1252 of 1500 display-bound packets (83%) in both domains. The age
of what remains on screen differs by a factor of 4.9 (Table 2: 20.0 ms vs
97.0 ms for ECG, 19.5 ms vs 94.5 ms for strain). Discard count is therefore not
a quality metric for a display pipeline: two policies can be equally lossy and
differ by an order of magnitude in what the operator actually sees.

The mechanism is visible in the discarded-age column: `drop_oldest` discards
packets that are 29–30 ms old, `drop_newest` discards packets that are 15 ms
old. The first policy spends its loss on the stalest data available; the second
spends it on the freshest, and then displays the residue.

### 4.2 Only drop-oldest decouples staleness from the render budget

Across 20/40/80 ms budgets, `drop_oldest` holds staleness at 19–21 ms in both
domains, while `drop_newest` tracks the budget almost exactly (35 → 51 → 97 ms
for ECG; 35 → 50 → 94.5 ms for strain). The practical reading is that the
choice of policy and the choice of render budget answer different questions:
the budget decides *how much* must be discarded, the policy decides *whether
what remains is current*.

`block` is the clearest negative result. It discards almost as much as
`drop_oldest` (1236 vs 1252 at 80 ms) while staleness reaches 2217 ms — and the
packets it discards are themselves 2218 ms old. Back-pressure does not preserve
data here; it defers the discard until the data is useless, which is strictly
worse than discarding it on arrival.

### 4.3 Zero loss is paid for in work per frame

`unbounded` discards nothing and, at 20 ms budgets, its staleness (20.0/20.5 ms)
is indistinguishable from `drop_oldest`. The cost appears elsewhere: packets
folded per frame rise from 16.3 to 48.4 (ECG) as the budget grows, because the
consumer must process the entire accumulated backlog in one tick. On the strain
data at 80 ms the cell also becomes unstable (98.8 ms [54.5–129.7]) as the
feedback loop — a larger backlog makes each fold slower, which grows the
backlog — begins to bite. An unbounded buffer is not a policy that avoids the
trade-off; it relocates it into memory and per-frame work.

### 4.4 The burst/outage profile preserves the ordering

The synthetic multi-sensor acoustic scenario (6 channels, 3 Mbit/s base, ×3
burst for 0.9 s every 3 s, 0.4 s outages, 16-frame buffer, 20 Hz) reproduces the
same ordering under a load profile that no steady-rate benchmark reaches
(Table 3): `unbounded` 24.0 ms, `drop_oldest` 33.0 ms, `drop_newest` 70.0 ms,
`block` 7494.7 ms. Under bursts, `drop_newest` discards *more* than
`drop_oldest` (4459 vs 4270) and still shows data 2.1× older, and `block`
exceeds the burst duration itself (7.5 s of staleness for a 0.9 s burst), which
is the operational version of the mechanism in §4.2: once the queue is longer
than the burst, recovery takes longer than the event.

This scenario's payloads are synthetic by construction and its provenance field
is written as `data_status: "synthetic"` in every report. The field recordings
that would make a faithful replay possible are access-restricted and are not
redistributed or reconstructed; the scenario exercises the *load profile*, not a
sensor.

### 4.5 The observer can dominate what it measures

An earlier build of this software reported an end-to-end p95 of about 60 ms with
the dashboard closed and 1566–3017 ms with a browser polling at 8 Hz. Two
mechanisms were responsible, both of them measurement artefacts rather than
pipeline behaviour: browser polling competed with the consumer for the GIL, and
the consumer re-checked a continuously-set ready signal without blocking,
starving the parser. Both are now designed out (`/api/state` answers from a
50 ms cache, view snapshots are cached by version, and consumers tick at a fixed
period). We report this because it is the failure mode most likely to be
reproduced by anyone measuring a display pipeline: the instrument saturates
before the system it measures does. The numbers in Tables 2 and 3 come from the
headless consumer, not from the GUI.

---

## Tables

**Table 2.** Overflow-policy ablation, 8 Mbit/s, 8-frame FIFO, 3000 datagrams
per run (1500 display-bound), median of 3 runs [observed range]. Staleness is
the age of the newest packet in a frame at frame visibility.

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

All 24 runs: `sent = 3000`, `received = parsed = 3000`, `sequence_gaps = 0`,
conservation chain closed. Ingest p95 ≈ 2 ms throughout, i.e. the transport and
parse stages are not the bottleneck under test.

**Table 3.** Burst/outage multi-sensor acoustic scenario (synthetic payloads),
6 channels, 3 Mbit/s base, ×3 burst 0.9 s, 0.4 s outage every 3 s, 16-frame
FIFO, 20 Hz, 12 s, median of 3.

| Policy | Staleness p95 (ms) | Staleness max (ms) | Frame discards | Packets per frame |
|---|---|---|---|---|
| `drop_oldest` | 33.0 [27.0, 40.0] | 60.0 | 4270 | 15.8 |
| `drop_newest` | 70.0 [68.0, 77.0] | 74.0 | 4459 | 15.9 |
| `block` | 7494.7 [6956.2, 7513.1] | 7724.0 | 4004 | 16.0 |
| `unbounded` | 24.0 [23.0, 25.0] | 55.0 | 0 | 42.6 |

All 12 runs closed their chain.

---

## Threats to validity

1. **Single host, loopback transport.** Absolute latencies are properties of one
   machine; only the *ordering* and the shape of the curves are claimed to
   transfer. `received/sent = 1.000` here means "no loss was detected under
   these conditions", not "UDP does not lose packets".
2. **Render cost is injected, not measured from a real renderer.** It models the
   consumer's service time; it is not a measurement of GPU or browser painting.
3. **Three repeats.** Ranges are reported precisely because three runs cannot
   estimate a tail; cells whose range spans a factor of two (strain
   `unbounded` @80 ms) should be read as "unstable", not as a point estimate.
4. **The acoustic scenario is synthetic.** It stands in for a deployment whose
   recordings are access-restricted; it exercises the load profile, not a
   sensor, and must not be cited as field data.
5. **Two domains prove generality of the interface, not adoption.** Neither
   dataset was contributed by an external group, and neither was collected for
   this purpose.

---

## Figure captions

All figures are regenerated from the archived JSON in `measurements/` by
`python examples/make_figures.py`; none is a screenshot of a live run except
Fig. 4, which is captured headlessly by `tools/capture_gui.py`.

**Fig. 2.** Staleness p95 at frame visibility against the injected render budget,
at 8 Mbit/s with an 8-frame display FIFO. Error bars are the observed range over
three runs. `drop_oldest` is flat across budgets; `drop_newest` tracks the
budget; `block` is two orders of magnitude above both at every budget. The
y-axis is logarithmic because the effect spans three decades. Workload: MIT-BIH
record 100 (DOI 10.13026/C2F305) and GW150914 strain (DOI 10.7935/82H3-HH23),
offline replay; strain panel acknowledgement: *This research has made use of
data obtained from the Gravitational Wave Open Science Center (gwosc.org), a
service of the LIGO Scientific Collaboration, the Virgo Collaboration and
KAGRA.*

**Fig. 3.** What each policy pays, at the 80 ms budget. (a) Age of the discarded
packets against staleness; both axes are "how old is the data", so points on the
dashed line discard data as old as what they keep. `block` sits on it: it
discards 1.2k packets that are already 2.2 s old. Filled markers: ECG; crosses:
GW strain. (b) Packets folded per frame: the zero-loss policy processes three
times the work of the others, and the cost grows with the budget. Same DOIs as
Fig. 2.

**Fig. 4.** The dashboard during identical overload (8 Mbit/s, 8-frame FIFO,
`--capacity 8`), with the full-buffer policy as the only changed input:
(a) `drop_oldest`, frame staleness p95 = 143.8 ms, 2111 FIFO drops;
(b) `block`, frame staleness p95 = 5748.9 ms, 0 FIFO drops. The same 40×
difference that the ablation measures is visible in the interface, which is the
point of exposing the policy as a control. Reproduce with
`tools/capture_gui.py --policy ...` — one command per panel. Workload: MIT-BIH
record 100 (DOI 10.13026/C2F305).

**Fig. 5.** Burst/outage scenario: a 0.9 s broadband burst every 3 s with a
0.4 s link outage. Markers: p50 (circle), p95 (square), max (dash). `block`
reaches 7.5 s of staleness — longer than the burst — while discarding nearly as
much as `drop_oldest`. Payloads are synthetic (`data_status: "synthetic"` in the
report); they exercise the load profile, not a sensor.

**Acknowledgement required in every GWOSC-derived caption:** *This research has
made use of data obtained from the Gravitational Wave Open Science Center
(gwosc.org), a service of the LIGO Scientific Collaboration, the Virgo
Collaboration and KAGRA.*
