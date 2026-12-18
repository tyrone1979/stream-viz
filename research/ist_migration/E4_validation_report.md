# E4 measurement-contract validation

Passed 77 / 77.
Host: dell-Precision-7920-Tower. Python 3.14.10.

The expected FIFO contents were produced by `tests/measurement_oracle/oracle.py`, which does not import `src.buffers`. Block timeout uses `block_budget = 0`, so the timeout path is taken on the first check. Capped-growth uses growth 2 and capacity 2 so the hard-cap path has to drop a packet. Post-fold staleness is `fold_clock - source timestamp of the newest sample in that fold`. The loopback case records UDP loss and still requires the frame conservation identity.

| Assertion | Expected | Observed | Result |
| --- | --- | --- | --- |
| drop_oldest: parser drained the source | `True` | `True` | pass |
| drop_oldest: kept sequence ids | `[4, 5]` | `[4, 5]` | pass |
| drop_oldest: discarded sequence ids | `[1, 2, 3]` | `[1, 2, 3]` | pass |
| drop_oldest: discard count | `3` | `3` | pass |
| drop_oldest: hard-cap discards | `0` | `0` | pass |
| drop_oldest: block-timeout discards | `0` | `0` | pass |
| drop_oldest: max occupancy | `2` | `2` | pass |
| drop_oldest: discard ages | `[17000, 18000, 19000]` | `[17000, 18000, 19000]` | pass |
| drop_oldest: pushed = kept + discarded | `5` | `5` | pass |
| drop_oldest: one staleness sample per folded view | `1` | `1` | pass |
| drop_oldest: post_fold_staleness = fold_clock - newest source timestamp | `25000` | `25000` | pass |
| drop_oldest: packets in the folded view | `2` | `2` | pass |
| drop_newest: parser drained the source | `True` | `True` | pass |
| drop_newest: kept sequence ids | `[1, 2]` | `[1, 2]` | pass |
| drop_newest: discarded sequence ids | `[3, 4, 5]` | `[3, 4, 5]` | pass |
| drop_newest: discard count | `3` | `3` | pass |
| drop_newest: hard-cap discards | `0` | `0` | pass |
| drop_newest: block-timeout discards | `0` | `0` | pass |
| drop_newest: max occupancy | `2` | `2` | pass |
| drop_newest: discard ages | `[15000, 16000, 17000]` | `[15000, 16000, 17000]` | pass |
| drop_newest: pushed = kept + discarded | `5` | `5` | pass |
| drop_newest: one staleness sample per folded view | `1` | `1` | pass |
| drop_newest: post_fold_staleness = fold_clock - newest source timestamp | `28000` | `28000` | pass |
| drop_newest: packets in the folded view | `2` | `2` | pass |
| block: parser drained the source | `True` | `True` | pass |
| block: kept sequence ids | `[1, 2]` | `[1, 2]` | pass |
| block: discarded sequence ids | `[3, 4]` | `[3, 4]` | pass |
| block: discard count | `2` | `2` | pass |
| block: hard-cap discards | `0` | `0` | pass |
| block: block-timeout discards | `2` | `2` | pass |
| block: max occupancy | `2` | `2` | pass |
| block: discard ages | `[16000, 17000]` | `[16000, 17000]` | pass |
| block: pushed = kept + discarded | `4` | `4` | pass |
| block: one staleness sample per folded view | `1` | `1` | pass |
| block: post_fold_staleness = fold_clock - newest source timestamp | `28000` | `28000` | pass |
| block: packets in the folded view | `2` | `2` | pass |
| block: block-timeout path triggered | `True` | `True` | pass |
| capped-growth: parser drained the source | `True` | `True` | pass |
| capped-growth: kept sequence ids | `[3, 4, 5, 6]` | `[3, 4, 5, 6]` | pass |
| capped-growth: discarded sequence ids | `[1, 2]` | `[1, 2]` | pass |
| capped-growth: discard count | `2` | `2` | pass |
| capped-growth: hard-cap discards | `2` | `2` | pass |
| capped-growth: block-timeout discards | `0` | `0` | pass |
| capped-growth: max occupancy | `4` | `4` | pass |
| capped-growth: discard ages | `[19800, 19900]` | `[19800, 19900]` | pass |
| capped-growth: pushed = kept + discarded | `6` | `6` | pass |
| capped-growth: one staleness sample per folded view | `1` | `1` | pass |
| capped-growth: post_fold_staleness = fold_clock - newest source timestamp | `29400` | `29400` | pass |
| capped-growth: packets in the folded view | `4` | `4` | pass |
| capped-growth: hard-cap path triggered | `True` | `True` | pass |
| routing: parser drained the source | `True` | `True` | pass |
| routing: kept sequence ids | `[1, 2, 4]` | `[1, 2, 4]` | pass |
| routing: parsed + malformed + duplicate = received | `6` | `6` | pass |
| routing: malformed discards | `1` | `1` | pass |
| routing: duplicate discards | `1` | `1` | pass |
| routing: audio parsed but not displayed | `1` | `1` | pass |
| routing: display packets pushed | `3` | `3` | pass |
| routing: pushed = displayed + fifo discards + shutdown + occupancy | `3` | `3` | pass |
| routing: folded views | `1` | `1` | pass |
| routing: post_fold_staleness = fold_clock - newest source timestamp | `26000` | `26000` | pass |
| shutdown: parser drained the source | `True` | `True` | pass |
| shutdown: residual packets | `3` | `3` | pass |
| shutdown: fifo discards | `0` | `0` | pass |
| shutdown: pushed = displayed + fifo discards + shutdown | `3` | `3` | pass |
| folds: first batch parsed | `True` | `True` | pass |
| folds: second batch parsed | `True` | `True` | pass |
| folds: first view packet count | `2` | `2` | pass |
| folds: second view packet count | `2` | `2` | pass |
| folds: view count | `2` | `2` | pass |
| folds: staleness sample 1 | `7500` | `7500` | pass |
| folds: staleness sample 2 | `7500` | `7500` | pass |
| folds: displayed = packets in both views | `4` | `4` | pass |
| udp: sender finished | `True` | `True` | pass |
| udp: at least one datagram received | `True` | `True` | pass |
| udp: parsed + parse discards + duplicates = received | `240` | `240` | pass |
| udp: frame conservation closed | `180` | `180` | pass |
| udp: sent recorded | `True` | `True` | pass |

Every assertion passed.
