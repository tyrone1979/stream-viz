# Replay experiments

Run from the repository root, with the virtualenv active and both open recordings downloaded.

```bash
python tools/fetch_dataset.py
python -m experiments.replay.build_inventory
python -m experiments.replay.run_e4
python -m experiments.replay.run_baseline_check
python -m experiments.replay.run_e1
python -m experiments.replay.run_e1b
python -m experiments.replay.run_e2
python -m experiments.replay.run_e2b
python -m experiments.replay.run_e3
python -m experiments.replay.analyze
```

`run_all.sh` does the same sequence after creating `.venv` and installing `requirements.txt`.

E1 defines the offered-load ratio as frame packets per second divided by `capacity / tick_s`. Frame packets are the spectrum and waveform datagrams. `tick_s` is `max(1/refresh_hz, consumer_delay_ms/1000)`, with refresh 50 Hz and a 20 ms consumer delay, so the tick is 20 ms. The primary matrix is mitdb, ratios 0.5, 0.8, 1.0, 1.25, 1.5, 2.0, 3.0, capacities 8, 16, 32, four policies, three executions. gwosc is a smaller check at ratios 0.5, 1.0 and 3.0, capacity 8.

E2 uses the ten seeds in `e2_seeds.json`. Seed 11 is the original scenario seed. Three executions of one seed are repeats, not extra workloads. Outputs are marked `data_status = synthetic`.

E1-B holds the producer at the E1 rate for ratio 2 and capacity 8, and varies capacity over 8, 16 and 32 packets.

E2-B keeps seed 11 and varies burst and outage together: 0.45 s / 0.20 s, 0.90 s / 0.40 s, and 1.80 s / 0.80 s. The middle profile is the E2 schedule.

E3 compares headless, a connected dashboard with two requests, and polling at 1, 4 and 8 Hz, on this version of the software.

A raw file that already exists is skipped. Delete that file before a rerun. Archived `measurements/policy_ablation.json` and `measurements/extreme_scenario.json` are not rewritten.
