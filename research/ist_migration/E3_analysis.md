# E3 observer effect

Raw runs 30, valid 30, invalid 0.
The dashboard under test is the one in this working tree. Earlier software versions are not used as a substitute.

| Mode | Policy | Staleness p95 median | Discards median | Parser pkt/s median | Process CPU median | Polls median | Request p50 ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| headless | drop-oldest | 5.0 | 811 | 1087.2 | 0.152 | 0 | 0.00 |
| headless | capped-growth (50×) | 5.0 | 0 | 1087.2 | 0.160 | 0 | 0.00 |
| connected_idle | drop-oldest | 5.0 | 810 | 1087.2 | 0.152 | 2 | 8.65 |
| connected_idle | capped-growth (50×) | 5.0 | 0 | 1087.2 | 0.157 | 2 | 8.08 |
| poll_1hz | drop-oldest | 5.0 | 812 | 1087.2 | 0.159 | 6 | 8.19 |
| poll_1hz | capped-growth (50×) | 5.0 | 0 | 1087.2 | 0.169 | 6 | 7.59 |
| poll_4hz | drop-oldest | 5.0 | 811 | 1087.2 | 0.181 | 24 | 7.97 |
| poll_4hz | capped-growth (50×) | 5.0 | 0 | 1087.2 | 0.187 | 24 | 7.26 |
| poll_8hz | drop-oldest | 5.0 | 813 | 1087.2 | 0.204 | 47 | 5.29 |
| poll_8hz | capped-growth (50×) | 5.0 | 0 | 1087.2 | 0.203 | 47 | 5.48 |

drop-oldest, headless versus 8 Hz: staleness p95 median 5.0 ms versus 5.0 ms; discards 811 versus 813.

