# E2 burst seeds

Raw runs 120, valid 120, invalid 0. Each seed is one workload. The three executions of a seed are repeats.
Payloads are synthetic. `workload.data_status` is `synthetic`.

| Seed | Policy | Staleness p95 median | Staleness max median | Discards median |
| --- | --- | --- | --- | --- |
| 11 | drop-oldest | 5.0 | 41.0 | 4160 |
| 11 | drop-newest | 42.0 | 44.0 | 4161 |
| 11 | block | 5998.6 | 6150.0 | 3634 |
| 11 | capped-growth (50×) | 7.0 | 51.0 | 0 |
| 19 | drop-oldest | 5.0 | 45.0 | 4158 |
| 19 | drop-newest | 42.0 | 45.0 | 4160 |
| 19 | block | 5996.6 | 6148.0 | 3633 |
| 19 | capped-growth (50×) | 7.0 | 44.0 | 0 |
| 29 | drop-oldest | 6.0 | 43.0 | 4160 |
| 29 | drop-newest | 42.0 | 50.0 | 4159 |
| 29 | block | 5995.6 | 6148.0 | 3633 |
| 29 | capped-growth (50×) | 7.0 | 45.0 | 0 |
| 37 | drop-oldest | 6.0 | 43.0 | 4160 |
| 37 | drop-newest | 42.0 | 45.0 | 4159 |
| 37 | block | 5998.6 | 6150.0 | 3633 |
| 37 | capped-growth (50×) | 7.0 | 43.0 | 0 |
| 53 | drop-oldest | 6.0 | 51.0 | 4160 |
| 53 | drop-newest | 42.0 | 50.0 | 4158 |
| 53 | block | 5995.6 | 6147.0 | 3633 |
| 53 | capped-growth (50×) | 7.0 | 42.0 | 0 |
| 71 | drop-oldest | 6.0 | 44.0 | 4160 |
| 71 | drop-newest | 42.0 | 43.0 | 4161 |
| 71 | block | 5994.5 | 6146.0 | 3633 |
| 71 | capped-growth (50×) | 7.0 | 44.0 | 0 |
| 89 | drop-oldest | 6.0 | 51.0 | 4158 |
| 89 | drop-newest | 42.0 | 45.0 | 4158 |
| 89 | block | 5994.6 | 6147.0 | 3634 |
| 89 | capped-growth (50×) | 7.0 | 48.0 | 0 |
| 113 | drop-oldest | 6.0 | 42.0 | 4160 |
| 113 | drop-newest | 42.0 | 50.0 | 4160 |
| 113 | block | 5997.6 | 6149.0 | 3633 |
| 113 | capped-growth (50×) | 7.0 | 41.0 | 0 |
| 131 | drop-oldest | 5.0 | 42.0 | 4160 |
| 131 | drop-newest | 42.0 | 45.0 | 4160 |
| 131 | block | 5996.6 | 6148.0 | 3634 |
| 131 | capped-growth (50×) | 7.0 | 42.0 | 0 |
| 149 | drop-oldest | 5.5 | 44.0 | 4159 |
| 149 | drop-newest | 42.0 | 44.0 | 4160 |
| 149 | block | 5993.6 | 6145.0 | 3633 |
| 149 | capped-growth (50×) | 7.0 | 42.0 | 0 |

Staleness order by seed (low median p95 first), and how many seeds share that order:

- 10 seed(s): drop-oldest, capped-growth (50×), drop-newest, block

Seeds whose staleness order matches seed 11: 10 / 10.

