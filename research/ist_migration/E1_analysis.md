# E1 rate and capacity

Primary recording `mitdb`: 252 valid runs, 0 invalid runs, across 84 cells.
Invalid runs stay in the raw files and are left out of the medians below.

Cell medians of post-fold staleness p95 (ms) and frame-FIFO discards:

| Ratio | Capacity | Policy | Staleness p95 median [min, max] | Discards median [min, max] | Max occupancy | Hard-cap |
| --- | --- | --- | --- | --- | --- | --- |
| 0.5 | 8 | block | 10.0 [9.0, 10.0] | 0 [0, 0] | 5 | 0 |
| 0.5 | 8 | drop-newest | 10.0 [9.0, 10.0] | 0 [0, 0] | 5 | 0 |
| 0.5 | 8 | drop-oldest | 9.0 [9.0, 9.4] | 0 [0, 0] | 5 | 0 |
| 0.5 | 8 | capped-growth (50×) | 9.0 [9.0, 9.0] | 0 [0, 0] | 5 | 0 |
| 0.5 | 16 | block | 6.0 [5.0, 6.0] | 0 [0, 0] | 9 | 0 |
| 0.5 | 16 | drop-newest | 6.0 [5.0, 6.0] | 0 [0, 0] | 9 | 0 |
| 0.5 | 16 | drop-oldest | 5.0 [5.0, 6.0] | 0 [0, 0] | 9 | 0 |
| 0.5 | 16 | capped-growth (50×) | 6.0 [6.0, 6.0] | 0 [0, 0] | 9 | 0 |
| 0.5 | 32 | block | 5.0 [5.0, 5.0] | 0 [0, 0] | 18 | 0 |
| 0.5 | 32 | drop-newest | 5.0 [4.0, 5.0] | 0 [0, 0] | 18 | 0 |
| 0.5 | 32 | drop-oldest | 5.0 [5.0, 5.0] | 0 [0, 0] | 18 | 0 |
| 0.5 | 32 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 18 | 0 |
| 0.8 | 8 | block | 6.0 [6.0, 7.0] | 0 [0, 0] | 8 | 0 |
| 0.8 | 8 | drop-newest | 6.0 [6.0, 6.0] | 0 [0, 0] | 8 | 0 |
| 0.8 | 8 | drop-oldest | 6.0 [5.0, 6.0] | 0 [0, 0] | 8 | 0 |
| 0.8 | 8 | capped-growth (50×) | 6.0 [6.0, 6.0] | 0 [0, 0] | 8 | 0 |
| 0.8 | 16 | block | 5.0 [5.0, 5.0] | 0 [0, 0] | 14 | 0 |
| 0.8 | 16 | drop-newest | 5.0 [5.0, 5.0] | 0 [0, 0] | 14 | 0 |
| 0.8 | 16 | drop-oldest | 5.0 [5.0, 5.0] | 0 [0, 0] | 14 | 0 |
| 0.8 | 16 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 14 | 0 |
| 0.8 | 32 | block | 5.0 [5.0, 5.0] | 0 [0, 0] | 28 | 0 |
| 0.8 | 32 | drop-newest | 5.0 [5.0, 5.1] | 0 [0, 0] | 28 | 0 |
| 0.8 | 32 | drop-oldest | 5.0 [5.0, 5.0] | 0 [0, 0] | 28 | 0 |
| 0.8 | 32 | capped-growth (50×) | 5.0 [5.0, 5.1] | 0 [0, 0] | 28 | 0 |
| 1.0 | 8 | block | 36.0 [35.0, 36.7] | 0 [0, 0] | 8 | 0 |
| 1.0 | 8 | drop-newest | 6.0 [6.0, 7.0] | 34 [28, 39] | 8 | 0 |
| 1.0 | 8 | drop-oldest | 5.0 [5.0, 5.0] | 32 [32, 38] | 8 | 0 |
| 1.0 | 8 | capped-growth (50×) | 6.0 [5.0, 6.0] | 0 [0, 0] | 9 | 0 |
| 1.0 | 16 | block | 20.0 [19.0, 20.4] | 0 [0, 0] | 16 | 0 |
| 1.0 | 16 | drop-newest | 5.0 [5.0, 6.0] | 59 [58, 61] | 16 | 0 |
| 1.0 | 16 | drop-oldest | 5.0 [5.0, 5.0] | 60 [46, 62] | 16 | 0 |
| 1.0 | 16 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 18 | 0 |
| 1.0 | 32 | block | 12.0 [11.0, 13.7] | 0 [0, 0] | 32 | 0 |
| 1.0 | 32 | drop-newest | 5.0 [5.0, 6.0] | 24 [24, 28] | 32 | 0 |
| 1.0 | 32 | drop-oldest | 5.0 [5.0, 5.0] | 20 [17, 22] | 32 | 0 |
| 1.0 | 32 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 34 | 0 |
| 1.25 | 8 | block | 595.2 [594.2, 598.2] | 284 [284, 289] | 8 | 0 |
| 1.25 | 8 | drop-newest | 9.6 [8.0, 10.0] | 310 [310, 312] | 8 | 0 |
| 1.25 | 8 | drop-oldest | 5.0 [5.0, 5.5] | 310 [308, 311] | 8 | 0 |
| 1.25 | 8 | capped-growth (50×) | 5.0 [5.0, 6.0] | 0 [0, 0] | 12 | 0 |
| 1.25 | 16 | block | 298.2 [296.2, 303.0] | 268 [262, 272] | 16 | 0 |
| 1.25 | 16 | drop-newest | 9.0 [9.0, 9.3] | 310 [309, 310] | 16 | 0 |
| 1.25 | 16 | drop-oldest | 4.3 [4.0, 5.0] | 311 [307, 311] | 16 | 0 |
| 1.25 | 16 | capped-growth (50×) | 5.0 [5.0, 6.0] | 0 [0, 0] | 22 | 0 |
| 1.25 | 32 | block | 151.6 [150.6, 155.5] | 228 [211, 228] | 32 | 0 |
| 1.25 | 32 | drop-newest | 9.0 [8.0, 9.0] | 304 [300, 308] | 32 | 0 |
| 1.25 | 32 | drop-oldest | 5.0 [5.0, 5.2] | 301 [300, 308] | 32 | 0 |
| 1.25 | 32 | capped-growth (50×) | 6.0 [5.2, 6.0] | 0 [0, 0] | 45 | 0 |
| 1.5 | 8 | block | 810.6 [809.4, 812.4] | 484 [484, 490] | 8 | 0 |
| 1.5 | 8 | drop-newest | 12.0 [12.0, 12.0] | 504 [504, 506] | 8 | 0 |
| 1.5 | 8 | drop-oldest | 5.0 [5.0, 5.0] | 505 [505, 505] | 8 | 0 |
| 1.5 | 8 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 14 | 0 |
| 1.5 | 16 | block | 407.3 [405.4, 408.3] | 462 [460, 468] | 16 | 0 |
| 1.5 | 16 | drop-newest | 12.0 [12.0, 12.0] | 505 [504, 506] | 16 | 0 |
| 1.5 | 16 | drop-oldest | 5.0 [5.0, 5.0] | 502 [502, 505] | 16 | 0 |
| 1.5 | 16 | capped-growth (50×) | 5.0 [4.0, 5.0] | 0 [0, 0] | 26 | 0 |
| 1.5 | 32 | block | 207.2 [207.2, 211.2] | 432 [408, 434] | 32 | 0 |
| 1.5 | 32 | drop-newest | 11.0 [11.0, 12.0] | 495 [495, 501] | 32 | 0 |
| 1.5 | 32 | drop-oldest | 4.5 [4.5, 4.5] | 498 [495, 502] | 32 | 0 |
| 1.5 | 32 | capped-growth (50×) | 7.0 [6.0, 7.0] | 0 [0, 0] | 53 | 0 |
| 2.0 | 8 | block | 911.3 [904.5, 913.5] | 732 [730, 732] | 8 | 0 |
| 2.0 | 8 | drop-newest | 15.0 [14.0, 15.0] | 752 [752, 754] | 8 | 0 |
| 2.0 | 8 | drop-oldest | 4.3 [4.0, 5.0] | 752 [752, 754] | 8 | 0 |
| 2.0 | 8 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 18 | 0 |
| 2.0 | 16 | block | 457.1 [452.0, 459.0] | 716 [714, 716] | 16 | 0 |
| 2.0 | 16 | drop-newest | 15.0 [14.7, 15.0] | 748 [748, 749] | 16 | 0 |
| 2.0 | 16 | drop-oldest | 4.7 [4.0, 5.0] | 748 [746, 748] | 16 | 0 |
| 2.0 | 16 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 35 | 0 |
| 2.0 | 32 | block | 228.5 [227.7, 236.2] | 668 [661, 680] | 32 | 0 |
| 2.0 | 32 | drop-newest | 16.0 [15.0, 16.0] | 748 [744, 758] | 32 | 0 |
| 2.0 | 32 | drop-oldest | 6.0 [6.0, 6.8] | 735 [732, 737] | 32 | 0 |
| 2.0 | 32 | capped-growth (50×) | 6.7 [5.0, 8.7] | 0 [0, 0] | 72 | 0 |
| 3.0 | 8 | block | 798.7 [798.7, 799.7] | 980 [980, 982] | 8 | 0 |
| 3.0 | 8 | drop-newest | 17.0 [17.0, 17.0] | 999 [996, 1002] | 8 | 0 |
| 3.0 | 8 | drop-oldest | 3.0 [3.0, 4.0] | 996 [996, 997] | 8 | 0 |
| 3.0 | 8 | capped-growth (50×) | 5.0 [5.0, 5.0] | 0 [0, 0] | 26 | 0 |
| 3.0 | 16 | block | 400.8 [400.3, 405.3] | 958 [956, 961] | 16 | 0 |
| 3.0 | 16 | drop-newest | 17.0 [17.0, 17.0] | 988 [988, 988] | 16 | 0 |
| 3.0 | 16 | drop-oldest | 4.0 [3.0, 4.0] | 996 [990, 1000] | 16 | 0 |
| 3.0 | 16 | capped-growth (50×) | 6.5 [6.0, 6.5] | 0 [0, 0] | 50 | 0 |
| 3.0 | 32 | block | 210.6 [210.6, 210.8] | 896 [892, 896] | 32 | 0 |
| 3.0 | 32 | drop-newest | 18.2 [18.0, 18.6] | 980 [970, 982] | 32 | 0 |
| 3.0 | 32 | drop-oldest | 7.4 [7.0, 8.0] | 974 [970, 974] | 32 | 0 |
| 3.0 | 32 | capped-growth (50×) | 12.2 [11.8, 13.4] | 0 [0, 0] | 104 | 0 |

Policy order by median staleness p95, then by median discards. Equal medians keep the fixed policy order and are ties.

- Ratio 0.50, capacity 8: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order drop-oldest, drop-newest, block, capped-growth (50×).
- Ratio 0.50, capacity 16: staleness order drop-oldest, drop-newest, block, capped-growth (50×). Discard order drop-oldest, drop-newest, block, capped-growth (50×).
- Ratio 0.50, capacity 32: staleness order drop-oldest, drop-newest, block, capped-growth (50×). Discard order drop-oldest, drop-newest, block, capped-growth (50×).
- Ratio 0.80, capacity 8: staleness order drop-oldest, drop-newest, block, capped-growth (50×). Discard order drop-oldest, drop-newest, block, capped-growth (50×).
- Ratio 0.80, capacity 16: staleness order drop-oldest, drop-newest, block, capped-growth (50×). Discard order drop-oldest, drop-newest, block, capped-growth (50×).
- Ratio 0.80, capacity 32: staleness order drop-oldest, drop-newest, block, capped-growth (50×). Discard order drop-oldest, drop-newest, block, capped-growth (50×).
- Ratio 1.00, capacity 8: staleness order drop-oldest, drop-newest, capped-growth (50×), block. Discard order block, capped-growth (50×), drop-oldest, drop-newest.
- Ratio 1.00, capacity 16: staleness order drop-oldest, drop-newest, capped-growth (50×), block. Discard order block, capped-growth (50×), drop-newest, drop-oldest.
- Ratio 1.00, capacity 32: staleness order drop-oldest, drop-newest, capped-growth (50×), block. Discard order block, capped-growth (50×), drop-oldest, drop-newest.
- Ratio 1.25, capacity 8: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 1.25, capacity 16: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-newest, drop-oldest.
- Ratio 1.25, capacity 32: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 1.50, capacity 8: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-newest, drop-oldest.
- Ratio 1.50, capacity 16: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 1.50, capacity 32: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-newest, drop-oldest.
- Ratio 2.00, capacity 8: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 2.00, capacity 16: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 2.00, capacity 32: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 3.00, capacity 8: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.
- Ratio 3.00, capacity 16: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-newest, drop-oldest.
- Ratio 3.00, capacity 32: staleness order drop-oldest, capped-growth (50×), drop-newest, block. Discard order capped-growth (50×), block, drop-oldest, drop-newest.

Distinct staleness orders across the mitdb matrix: 3. Distinct discard orders: 5.
The order is not the same in every cell. That change is part of the result.

Second recording `gwosc`: 12 cells (ratios 0.5, 1.0, 3.0, capacity 8).
- ratio 0.5 block: staleness p95 9.0 ms, discards 0.
- ratio 0.5 drop-newest: staleness p95 9.0 ms, discards 0.
- ratio 0.5 drop-oldest: staleness p95 9.0 ms, discards 0.
- ratio 0.5 capped-growth (50×): staleness p95 9.0 ms, discards 0.
- ratio 1.0 block: staleness p95 36.0 ms, discards 0.
- ratio 1.0 drop-newest: staleness p95 6.0 ms, discards 35.
- ratio 1.0 drop-oldest: staleness p95 6.0 ms, discards 32.
- ratio 1.0 capped-growth (50×): staleness p95 6.0 ms, discards 0.
- ratio 3.0 block: staleness p95 810.0 ms, discards 980.
- ratio 3.0 drop-newest: staleness p95 17.0 ms, discards 1002.
- ratio 3.0 drop-oldest: staleness p95 3.9 ms, discards 1004.
- ratio 3.0 capped-growth (50×): staleness p95 5.0 ms, discards 0.

