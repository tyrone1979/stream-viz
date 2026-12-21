# IST migration audit

Date: 2026-12-08. Working tree was already dirty before this audit. Nothing was reset.

## Journal

Information and Software Technology, looked up in the local SCIE/EI database (not from memory):

- Indexes: SCIE, EI
- ISSN 0950-5849, eISSN 1873-6025
- Publisher: Elsevier B.V., Netherlands
- Impact factor 4.6, JCR quartile Q1, JCI 1.03
- WoS categories: COMPUTER SCIENCE, INFORMATION SYSTEMS; COMPUTER SCIENCE, SOFTWARE ENGINEERING
- EI subjects: Computer Science Applications, Information Systems, Software
- EI status: Active

## What exists

- Pipeline: separate-process UDP sender, receiver, parser, source FIFO (capacity 4096), frame FIFO (capacity under test), one consumer thread.
- Policies in `src/buffers.py`: `drop_oldest`, `drop_newest`, `block` (wait up to `block_budget`, default 2 s, then drop), `unbounded` (grow to `capacity * unbounded_growth`, default 50, then drop oldest and increment `dropped_hard_cap`).
- Staleness is stamped in `ViewState.ingest` when the fold finishes: `now_ms() - newest packet timestamp`.
- The detector in `examples/run_anomaly_eval.py` reads the clock after `ingest` and before `observe`.
- Dashboard state is cached for 50 ms (`src/gui.py`). Headless runs set `enable_display=False`.
- Archived results, not modified: `measurements/policy_ablation.json` (72 runs), `measurements/extreme_scenario.json` (12 runs), `measurements/anomaly_detection.json`, `measurements/adapter_contract.json`.
- SoftwareX manuscript now lives in `paper/softx/` (main.tex, main.pdf, figures). Baseline commit named by that manuscript: `c97855ebe3597a4b2c483977fc4065645d66dc22`, tag v1.1.0. HEAD is later (`aa72d3b` plus uncommitted edits).

## Reusable without new runs

The 72-run ablation, 12-run burst scenario (seed 11), detector ages, and adapter-contract fixture. These stay the baseline. They are one offered-load point (about 8 Mbit/s, frame capacity 8 or 16), not a rate-capacity matrix.

## Missing for the IST design

- E1 rate-capacity matrix is not implemented. A ratio defined as producer offered work over consumer service capacity needs an explicit conversion from the current Mbit/s and injected `consumer_delay_ms` knobs. That conversion is not yet coded.
- E2 has one seed (11) in `ArrayScenarioSpec`. Nine further seeds have not been run.
- E3 has not been run on the current code. The 50 ms cache is implemented; its effect on staleness is not measured here.
- E4: an independent oracle now lives in `tests/measurement_oracle/`. It checks FIFO accept/drop identity and the post-fold staleness stamp. It does not yet drive the full UDP conservation chain.
- No Zenodo DOI exists in the repository. None was invented.

## Constraint

New IST results are not written into a manuscript until the corresponding runs exist. `paper/ist/` is the destination for that manuscript.
