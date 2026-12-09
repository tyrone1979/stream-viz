# StreamViz

**An experimental testbed for data-loss and freshness trade-offs in acquisition-to-display pipelines.**

When a display cannot keep up with its source, the buffer's admission policy decides which samples are kept and how old the displayed state is. A discard count leaves that age unmeasured. StreamViz runs one input through four admission policies and records buffer-level data loss and displayed-state freshness together.

An independent producer replays two open recordings and a synthetic burst into one consumer. The policies are drop-oldest, drop-newest, block, and capped-growth (50× nominal capacity). Buffer-level data loss counts frame-FIFO admission discards. UDP datagram loss is counted separately. Freshness is the age of the newest sample when the fold finishes.

The manuscript is `paper/ist/main.tex`, with supplementary material in `paper/ist/supplementary.tex`. On the tested host and workloads, discard counts alone miss a loss–freshness split. The numbers use an injected service time and loopback UDP, and they do not name a universally preferable policy.

## Authors

Lei Zhao, Jing Lu, Ling Kang, and Quan Guo — Research Institute, Dalian Neusoft University of Information.
Fujin Huang — Dalian Scientific Test and Control Technology Institute.
Xinning Liu, Yao Wu, and Li Han — School of Software, Dalian Neusoft University of Information.
Yanli Xing — School of Intelligence and Electronic Engineering, Dalian Neusoft University of Information.
Jiayi Lin — School of Digital Art and Design, Dalian Neusoft University of Information.

Corresponding authors: Ling Kang (kangling@neusoft.edu.cn) and Quan Guo (guoquan@neusoft.edu.cn).

Lei Zhao: Conceptualization, Methodology, Software, Investigation, Writing – original draft.
Jing Lu: Data curation, Writing – review & editing.
Fujin Huang: Visualization.
Xinning Liu: Software, Validation, Visualization, Writing – review & editing.
Yanli Xing: Investigation.
Jiayi Lin: Writing – original draft.
Yao Wu: Visualization.
Li Han: Visualization.
Ling Kang: Supervision, Writing – review & editing.
Quan Guo: Supervision, Writing – review & editing.

This work was supported by the Liaoning Provincial Department of Education (Grant Nos. LJ232513631003, LJ212513631003, LJ242613631002, and LJ212613631002). The funder had no role in study design, analysis, interpretation, or the decision to submit.

## Pipeline

```
independent producer  --loopback UDP-->  receiver thread  -->  source FIFO
                                                    |
                                                    v
                                             parser thread
                                                    |
                              spectrum and waveform packets
                                                    v
                                               frame FIFO
                                                    |
                                                    v
                          one consumer: drain, fold, stamp freshness
                                                    |
                                                    v
                          dashboard reads a cached copy of the view
```

One consumer thread is the only reader of the frame FIFO. On each tick it drains the FIFO, folds the batch into a view state, and stamps freshness when the fold returns. The stamp is written before any later reader of the batch. The dashboard, when enabled, reads a cached copy of the view.

Each recorded frame emits four datagrams in a fixed order. The spectrum datagram and the waveform datagram enter the frame FIFO. The other two datagrams do not.

In the configuration used for the 594 replay runs, one policy is installed on both FIFOs. The frame-FIFO capacity \(C\) is 8, 16, or 32 packets in the rate matrix and 16 packets in the burst scenario. The source FIFO holds 4096 datagrams and receives the same policy. The 30 s matrix pins the source FIFO to drop-oldest at capacity 64 and changes only the frame FIFO.

| Policy | Constructor value | Behaviour in the reported runs |
| --- | --- | --- |
| drop-oldest | `drop_oldest` | Append the arrival and evict the head while the FIFO is over its limit |
| drop-newest | `drop_newest` | Refuse the arrival when the FIFO is full |
| block | `block` | Wait up to 2 s, then drop the arrival |
| capped-growth | `unbounded` | Grow to \(L = 50C\), then drop the oldest and count a hard-cap discard |

Capped-growth is a bounded queue. The constructor and the stored policy name remain `unbounded`, so runners written against that identifier still select this policy.

The consumer tick is `t = max(1/f, d/1000)`, with `f` in hertz and `d` the injected service time in milliseconds. In the rate matrix, `f = 50` and `d = 20`, so `t = 20` ms. With link rate `R` in Mbit/s and mean datagram size `b` in bytes, the offered frame rate is `lambda_frame = (1/2) * R * 1e6 / (8 * b)`, the service rate is `lambda_svc = C / t`, and the nominal offered-load ratio is `rho = lambda_frame / lambda_svc`. The one-half is the fraction of datagrams that enter the frame FIFO. `rho` chooses `R` from the configured tick of 20 ms.

## Measurement contract

For a non-empty folded batch, post-fold staleness is the fold-completion time minus the newest source timestamp in that batch. The clock is read after the samples have been written into the view. One staleness sample is stored per non-empty batch. The injected render budget is the consumer's minimum tick.

| Name | Definition |
| --- | --- |
| Sent, received, parsed | Datagrams handed to UDP, accepted by the receiver, and decoded |
| Displayed | Packets accepted by the consumer fold |
| Frame-FIFO admission discards | Display packets dropped by the frame FIFO |
| Source-FIFO discards | Datagrams refused by the source FIFO. The 594 runs use 4096 slots. The 30 s matrix uses 64 |
| Shutdown discards | Packets removed by the consumer's final drain and not folded |
| Residual occupancy | Packets still in the frame FIFO when the report is read, after that drain |
| Discard age | Age of a discarded item at the drop, using the source timestamp on the frame FIFO |
| Post-fold staleness | Fold-completion time minus the newest source timestamp in the batch |
| Conservation | Parsed display packets equal displayed packets plus FIFO discards, shutdown discards, and residual occupancy |

A run is valid when the frame chain closes: parsed display packets equal displayed packets plus frame-FIFO discards, shutdown discards, and residual occupancy. Parsed display packets are spectrum and waveform packets. UDP datagram loss is sent minus received, recorded at the transport boundary. Source-FIFO datagram discards are counted separately. The counters keep their units: source-FIFO discards are datagrams, and frame-FIFO admission discards are display packets.

The oracle lives in `tests/measurement_oracle/`. It derives the expected queue state from the admission rules and does not import the production buffer. The comparison drives `BoundedFIFO` with the same arrivals. The 77 assertions are pre-constructed queue-policy cases, and the oracle matched all 77. Its scope is those constructed cases. It is a check of the queue rules on those inputs.

## Quick start

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
python tools/fetch_dataset.py
```

`numpy` and `matplotlib` are the third-party dependencies declared for the runners. Fetch both open recordings before a replay. The IST runners are started from the repository root:

```bash
python -m experiments.ist.run_e1
python -m experiments.ist.run_e1b
python -m experiments.ist.run_e2
python -m experiments.ist.run_e2b
python -m experiments.ist.run_e3
python -m experiments.ist.run_e1_fixed
python -m experiments.ist.run_e4
```

`experiments/ist/run_all.sh` creates `.venv`, installs `requirements.txt`, and runs the E1–E3 sequence. A raw file that already exists is skipped. The archived records under `measurements/ist/` are the runs the manuscript reports.

The budget sweep is `examples/run_policy_ablation.py`. The burst figure is `examples/run_extreme_scenario.py`. Figures for those two files are drawn by `examples/make_figures.py`. Cell medians of E1–E3 are recomputed by `experiments/ist/analyze.py`.

```bash
python examples/run_gui.py --source mitdb
python examples/run_gui.py --source gwosc
```

The dashboard binds to `127.0.0.1` (default port 8765). The six-second captures in the manuscript use 8 Mbit/s, a frame FIFO of 8 packets, and MIT-BIH record 100.

## Reported runs

Every reported run used one host: a Dell Precision 7920 (64 hardware threads), Ubuntu 24.04, kernel 7.0.0-42-generic, Python 3.14.10. The producer was a separate process. Medians are medians of the three executions of one configuration. Those three executions replay the same workload. Packets and frames are not treated as independent replicates.

| Batch | Runs | Runner | Raw record |
| --- | --- | --- | --- |
| E1, load matrix | 288 | `experiments/ist/run_e1.py` | `measurements/ist/E1_rate_capacity/raw/` |
| E1-B, fixed rate | 36 | `experiments/ist/run_e1b.py` | `measurements/ist/E1B_fixed_rate/raw/` |
| E2, ten seeds | 120 | `experiments/ist/run_e2.py` | `measurements/ist/E2_burst_robustness/raw/` |
| E2-B, three profiles | 36 | `experiments/ist/run_e2b.py` | `measurements/ist/E2B_burst_profiles/raw/` |
| E3, dashboard polling | 30 | `experiments/ist/run_e3.py` | `measurements/ist/E3_observer_effect/raw/` |
| Budget sweep | 72 | `examples/run_policy_ablation.py` | `measurements/ist/budget_rerun/policy_ablation.json` |
| Burst figure | 12 | `examples/run_extreme_scenario.py` | `measurements/ist/burst_rerun/extreme_scenario.json` |
| E1-C, 30 s, source pinned | 126 | `experiments/ist/run_e1_fixed.py` | `measurements/ist/E1C_fixed_duration/raw/` |
| Oracle | 77 assertions | `experiments/ist/run_e4.py` | `measurements/ist/E4_measurement_validation/oracle_results.json` |

E4 sits outside the 594 replay runs. E1-C is a further batch and is reported apart from the 594. All 594 replay runs closed the conservation identity, and all 126 runs of the 30 s matrix closed it.

E1 uses ratios 0.5, 0.8, 1.0, 1.25, 1.5, 2.0, and 3.0, capacities 8, 16, and 32 packets, and 3000 datagrams per run, on MIT-BIH record 100. The GW150914 subset uses ratios 0.5, 1.0, and 3.0 at capacity 8. E1-B holds the producer at 11.776 Mbit/s and changes only the frame-FIFO capacity. E2 uses 6 channels, a 3 Mbit/s baseline, a 3× burst for 0.9 s every 3 s, a 0.4 s outage, a frame FIFO of 16 packets, and a 20 Hz consumer, for 12 s. Seeds are 11, 19, 29, 37, 53, 71, 89, 113, 131, and 149. The seed changes the synthesized samples. The burst schedule is a function of time. Outputs are marked synthetic. E3 replays record 100 at 8 Mbit/s into a capacity-8 FIFO for 6000 datagrams, with drop-oldest and capped-growth, headless, contacted twice, and polled at 1, 4, and 8 Hz.

### 3000-datagram matrix

Below saturation the policies discarded nothing. At ratio 0.5 and a frame FIFO of 8 packets, post-fold staleness p95 was 9.0 ms for drop-oldest and capped-growth and 10.0 ms for drop-newest and block.

At ratio 2 and 8 packets on record 100, drop-oldest and drop-newest discarded 752 packets, at 4.35 ms and 15.0 ms. The three drop-oldest executions are 4.0, 4.35, and 5.0 ms. Block discarded 732 packets at 911.3 ms. That block figure includes the source-FIFO backlog: the three executions reached source occupancies of 1034, 1033, and 1033 datagrams while the frame FIFO stayed at 8. Capped-growth discarded nothing. Its maximum occupancy was 18, below the hard cap of 400.

On that 3000-datagram matrix, block's staleness grows through the run and its p95 tracks the run length. At ratio 1.25 the three block runs last 3.0, 1.5, and 0.75 s, at 7.360, 14.720, and 29.440 Mbit/s, and the least-squares slopes are 207.0, 207.1, and 207.5 ms/s. From ratio 1.25 upward the staleness medians separate as drop-oldest, then capped-growth, then drop-newest, then block. At ratios 0.5 and 0.8 the medians are ties within about 1 ms and the discard column is zero.

At a fixed 11.776 Mbit/s, 8 packets still separate the policies (drop-oldest 4.0 ms and 752 discards, drop-newest 14.35 ms and 752, block 903.5 ms and 736). At 32 packets the implied ratio is 0.5, every policy discards nothing, and the staleness median is 5.0 ms.

The budget sweep fixes the link at 8 Mbit/s and a frame FIFO of 8 packets, and varies the injected budget over 20, 40, and 80 ms, on both recordings (72 runs). The file records `seconds_per_run` as 30.0. Each execution sent 3000 datagrams and lasted 3.26–3.37 s. On record 100, drop-oldest stays at 5.0 ms while its discards rise from 402 to 945 to 1212. Drop-newest rises from 10.0 ms to 30.0 ms to 70.0 ms. Block rises from 715.5 ms to 1659.6 ms to 2125.8 ms.

### 30 s matrix, source FIFO pinned

Every policy in this matrix, including block, keeps the source FIFO at drop-oldest with capacity 64. The run is 30 s. Every 30 s cell had between 1481 and 1489 non-empty folds. The measured tick stayed between 20.5 and 20.6 ms, and the effective load stayed within 0.07 of the nominal ratio.

| Ratio | Capacity | Policy | Staleness p95 (ms) | Frame-FIFO discards (packets) | Source-FIFO discards (datagrams) | Display-bound source discards (datagrams) |
| --- | --- | --- | --- | --- | --- | --- |
| 1.25 | 8 | drop-oldest | 5.0 | 3114 | 0 | 0 |
| 1.25 | 8 | drop-newest | 9.0 | 3094 | 0 | 0 |
| 1.25 | 8 | block | 87 | 18 | 6130 | 3064 |
| 1.25 | 8 | capped-growth | 5.0 | 0 | 0 | 0 |
| 2.0 | 8 | drop-oldest | 5.0 | 12097 | 0 | 0 |
| 2.0 | 8 | drop-newest | 15.0 | 12106 | 0 | 0 |
| 2.0 | 8 | block | 88 | 28 | 24105 | 12053 |
| 2.0 | 8 | capped-growth | 5.0 | 0 | 0 | 0 |

Medians of three executions. Display-bound source discards are the display-bound datagrams sent minus the display packets parsed. The raw record does not store the header of each discarded datagram. On the 27 runs with source-FIFO discards, that count differs from half the source-FIFO discards by at most two datagrams. At ratio 1.25 and 8 packets, block's display-packet loss is 3082: the 18 frame-FIFO discards plus the 3064 display-bound source datagrams, which is 0.99 times drop-oldest. Across the nine cells at ratios 1.25, 1.5, and 2.0 the three discarding policies stay within 2% on that counted display-packet loss. Block's p95 is 4.3 to 18 times drop-oldest. At the same ratio 1.25, block's p95 is 87, 48, and 27 ms at capacities 8, 16, and 32.

Under this 30 s configuration, with the source FIFO fixed to drop-oldest at capacity 64, block's cell-median slope on the 20 ms tick is 0.004 to 0.107 ms/s. The thirty 20 ms-tick executions span −0.013 to 0.136 ms/s. Within the 30 s matrix the run length and the source FIFO stay fixed, and only the frame-FIFO policy changes. The comparison with the 3000-datagram matrix changes the run length, the source policy, and the source capacity together.

The 50× limit binds when one tick is long enough to fill it. At 11.776 Mbit/s, capacity 8, and an injected tick of 800 ms, three capped-growth executions reached occupancy 400 and a hard-cap median of 8833. Discarded packets have median age 501 ms, and the staleness p95 is 25 ms on 37 folds. Drop-oldest on the same check discarded 23697 frame packets at 4.0 ms, and those discarded packets have median age 11 ms. The measured tick was 826 ms. On the 20 ms matrix the 50× cap does not bind. The largest occupancy there is 73, and the cap is at least 400.

### Burst, dashboard, and oracle

On E2 seed 11 the staleness p95 medians were 5.0 ms (drop-oldest, 4160 discards), 7.0 ms (capped-growth, 0 discards), 42.0 ms (drop-newest, 4161 discards), and 5998.6 ms (block, 3634 discards). The same order appeared for all ten seeds. The burst figure is a separate execution of that schedule: block's staleness p95 median is 5989.6 ms and the median of the per-run maxima is 6142.0 ms. E2-B changes burst and outage together on seed 11. The order stays drop-oldest, capped-growth, drop-newest, block. Drop-oldest stays at 5.0–6.0 ms while its discards rise from 2710 to 4160 to 7058. Block's staleness median rises from 5041.9 ms to 5996.6 ms to 7511.9 ms.

Across the five E3 observation modes the staleness p95 median stays 5.0 ms. For drop-oldest, process CPU rises from 0.152 cores with no dashboard to 0.204 cores at 8 Hz.

The independently implemented oracle passed all 77 assertions on the constructed queue-policy cases.

The six-second dashboard capture at 8 Mbit/s, capacity 8, and record 100 is a picture of the display, separate from the timed batches in the tables above. Drop-oldest: post-fold staleness p95 143.8 ms, 2111 frame-FIFO drops, 7616 datagrams parsed. Block: p95 5748.9 ms, 0 frame-FIFO drops, 3201 datagrams parsed. The spectrogram, waveform, and spectrum are the folded view. The staleness readout is the post-fold stamp.

On the cells actually run, a fresh folded view went with drop-oldest, and zero frame-FIFO discards went with capped-growth while the 50× limit was not reached. Block waits on the producer, and on these overloads it aged the view. Those are descriptions of the measured cells.

## Recordings

The primary recording is MIT-BIH Arrhythmia Database record 100 (Moody and Mark, 2001, doi:10.1109/51.932724; Goldberger et al., 2000, doi:10.1161/01.CIR.101.23.e215). The strain subset is the public GW150914 release (Abbott et al., 2021, doi:10.1016/j.softx.2021.100658). Record 100 was obtained from PhysioNet. The GW150914 strain data were obtained from the Gravitational Wave Open Science Center. Both recordings are downloaded and checksum-verified by `tools/fetch_dataset.py`. `data/` is git-ignored.

The burst workload is generated by `src/scenarios.py` and written with `data_status: synthetic`. It is a seeded load profile.

`src/datasets.py` registers a recording behind one loader. `third_party_adapter_template.py` is a loader plus a `--check` mode against `validate_record`.

## Dashboard

`examples/run_gui.py` serves the same pipeline with a browser on the cached view.

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/` | GET | dashboard (`webui/`) |
| `/api/state` | GET | folded view, metrics, dataset registry |
| `/api/control` | POST | start, stop, or export, including `overflow_policy` |
| `/api/figure` | POST | export the current view as PNG |

The policy control accepts `drop_oldest`, `drop_newest`, `block`, and `unbounded`. The page starts on `drop_oldest`. Headless capture of the same server is `tools/capture_gui.py`.

## What a checkout recovers

The metadata of E1, E1-B, E2, E2-B, and E3 records git head `aa72d3bf2fe1b8c4a94f55609ae2c521ea55e929` together with 23 dirty files. It stores SHA-256 digests of six source files and does not store the names of those 23 files. Checking out that head does not recover the tree that produced those batches. The budget-sweep file and the burst-figure file do not carry a commit field.

The `src/pipeline.py` digest stored for E1–E3 is `1a9cf2e4c7d3e8edff586038ccf33aa261e8fb63fcf43032e7d6f13bc3c3ef31`. The `src/pipeline.py` that produced the 126 runs of the 30 s matrix has SHA-256 `b7e83bc6066adff8f7b9e62f061800bd669a1b04eaf652b36073da4660ac8387`. That digest is the digest of `src/pipeline.py` in this repository. It is a different file from the E1–E3 pipeline digest. Those 126 runs were produced on a host that is not a git checkout. The manuscript names the repository address and these file digests.

## Layout

| Path | Role in the reported pipeline |
| --- | --- |
| `src/protocol.py` | datagram format and header checks |
| `src/buffers.py` | FIFO and the four admission policies |
| `src/receiver.py` | UDP receive thread |
| `src/parser.py` | decode, gap and duplicate counts, routing into the frame FIFO |
| `src/pipeline.py` | configuration, lifecycle, conservation report |
| `src/viewstate.py` | folded view and the post-fold stamp |
| `src/datasets.py` | recording registry |
| `src/open_dataset.py` | replay of a registered recording |
| `src/scenarios.py` | synthetic burst profile |
| `src/gui.py` | localhost dashboard on the cached view |
| `experiments/ist/` | runners for the batches above |
| `measurements/ist/` | raw records behind the manuscript tables |
| `paper/ist/` | manuscript and supplementary material |
| `tests/measurement_oracle/` | independent queue-policy oracle |

## Scope of the reported numbers

Post-fold staleness is the age of the folded view at the moment the fold finishes. The consumer delay is injected service time. Discard age uses the source timestamp on the frame FIFO and the arrival time on the source FIFO.

Loopback UDP removes wide-area loss. Three executions estimate scatter of one configuration. No significance test is reported. The 50× frame-FIFO cap produced no hard-cap discards in the 594 runs or in the 30 s matrix. The 800 ms tick is the run that reaches occupancy 400. A replication on another host can move the numeric table even when the chain still closes.

The appropriate use of the testbed is to observe how a configuration distributes cost across loss, freshness, and retained work, for the workloads and the host that were actually run.

## Data availability

The data is available at https://www.github.com/tyrone1979/stream-viz.

That address redirects to https://github.com/tyrone1979/stream-viz.

## License

MIT. See `LICENSE`.
