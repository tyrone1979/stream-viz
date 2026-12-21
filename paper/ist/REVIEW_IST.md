# Peer Review — Information and Software Technology（修订版 v5）

**Manuscript:** StreamViz: an experimental testbed for data-loss and freshness trade-offs in acquisition-to-display pipelines
**Type:** Tool / measurement paper
**Reviewed version:** `main.tex` (14:33) + `supplementary.tex` (14:34), `main.pdf` 13 pages, supplementary 8 pages, 2026-12-09
**Recommendation:** **Accept**

---

## 1. Status of the v4 comments

Comments 1–3 are made.

| v4 item | Status | Check |
|---|---|---|
| 1 Dangling phrase in the conclusion | Done | The paragraph now reads "The 30 s matrix in Section 5.2 holds the run length and the source FIFO fixed, and changes only the frame-FIFO policy." |
| 2 Abstract led with the 3000-datagram numbers | Done | The abstract now reports the 30 s matrix: scaled loss within 2% at ratio 1.25 and 8 packets, p95 of 5.0, 9.0 and 87 ms for drop-oldest, drop-newest and block; block's 87, 48, 27 ms at capacities 8, 16, 32; the cap binding on the 800 ms tick; and the 126 runs closing the chain. These values match the raw records checked in v3 and v4. |
| 3 Inference stated as fact | Done | Section 5.2 now says "That ramp is consistent with a backlog in the 4096-slot source FIFO under block." |

---

## 2. One item to finish before submission

**The 126 runs that the abstract now reports are not at the data availability address.**

- The address in the main text is `www.github.com/tyrone1979/stream-viz`. The repository is public and redirects to `github.com/tyrone1979/stream-viz`, as the supplementary material says.
- The public repository (`main` branch, last pushed 08:17 on 2026-12-09) contains the E1 to E3 measurements and the earlier analysis scripts.
- It does not contain `measurements/ist/E1C_fixed_duration/`, `experiments/replay/run_e1_fixed.py`, any file under `paper/`, or the version of `src/pipeline.py` that the 30 s matrix ran (digest `b7e83bc6…`). All four return "not found" on the public repository.
- In the local working copy these files exist but are not committed. The working copy has 48 uncommitted changes, including the script, the 126 records, `src/pipeline.py` and both manuscript sources.
- The local repository tracks a different remote (a Gitee address, on branch `master`); the paper cites GitHub (branch `main`).

Suggestion: commit these files and push them to the cited repository before submission. If the manuscript or the repository is to be archived, a release tag or an archive DOI would also fix the version that the paper refers to.

A smaller point of the same kind: the metadata of the 30 s matrix records the git head but no dirty-file count (`dirty` is empty), whereas the earlier batches record 23 dirty files. The supplementary material gives the digests, so the file contents are still identifiable.

---

## 3. Remaining comments (none affects the results)

1. **Layout warnings.** The build log still reports strips that are slightly taller than the page (0.9, 5.6, 6.6 and 21.9 pt) and three pages flagged as containing only floats. I rendered pages 6, 8 and 9 at low resolution and saw no caption or table cut off, so this is cosmetic. The 21.9 pt strip is new since v4.

2. **Still open from earlier reviews, at the authors' choice:** the related-work section cites no queue-management or backpressure work (for example RED, CoDel, bufferbloat); the figures written by the analysis script are saved at 160 dpi.

---

## 4. Overall

The paper now does what a testbed paper should. It defines a measurement contract, shows that the counters close on every run (594 replay runs, 126 fixed-duration runs, 77 oracle assertions), and shows a case where the stored series change the reading of a summary table. The equal-loss result in the 30 s matrix extends the loss–freshness split to block under equal run length and equal fold counts, and the abstract now leads with that result. The limits of the evidence are stated in the text rather than left for the reader to find.

I recommend acceptance. The data and the script for the 126 runs should be pushed before submission.
