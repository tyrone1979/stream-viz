# StreamViz probe report

Generated 2026-12-18 15:51 from 387 runs in 6 campaign directories.

## Environment

- `neusoft` · Linux-5.4.0-216-generic-x86_64-with-glibc2.31 · Python 3.11.13 (387 runs)

Systems under test: `amqp`, `amqp-silent_drop`, `etcd`, `flink`, `flink-reorder`, `kafka`, `loopback-delay`, `loopback-duplicate`, `loopback-healthy`, `loopback-outage`, `loopback-reorder`, `loopback-silent_drop`, `loopback-stale_view`, `mqtt-duplicate`, `mqtt-qos0`, `mqtt-qos1`, `nats-core`, `nats-js`, `redis`, `redis-delay`, `redis-duplicate`, `redis-healthy`, `redis-outage`, `redis-reorder`, `redis-silent_drop`, `redis-stale_view`, `rocketmq`, `rocketmq-delay`, `spark`, `spark-silent_drop`

## contract

80 runs · PASS 80

| system | runs | verdict | worst p95 staleness (ms) | worst loss | unexplained frames | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `etcd` | 16 | PASS 16 | 20.8 | 1.2% | 0 | — |
| `kafka` | 16 | PASS 16 | 21.7 | 0.0% | 0 | — |
| `nats-core` | 16 | PASS 16 | 18.2 | 0.0% | 0 | — |
| `nats-js` | 16 | PASS 16 | 19.0 | 0.0% | 0 | — |
| `redis` | 16 | PASS 16 | 19.5 | 0.0% | 0 | — |

**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)

| policy | `etcd` | `kafka` | `nats-core` | `nats-js` | `redis` |
| --- | --- | --- | --- | --- | --- |
| drop-oldest | 16.7 ms / 0.9% | 20.7 ms / 0.0% | 16.9 ms / 0.0% | 18.4 ms / 0.0% | 19.5 ms / 0.0% |
| drop-newest | 20.8 ms / 1.2% | 21.7 ms / 0.0% | 15.6 ms / 0.0% | 19.0 ms / 0.0% | 13.9 ms / 0.0% |
| block | 20.2 ms / 0.0% | 17.0 ms / 0.0% | 18.2 ms / 0.0% | 18.2 ms / 0.0% | 16.8 ms / 0.0% |
| capped-growth | 17.9 ms / 0.0% | 18.4 ms / 0.0% | 15.2 ms / 0.0% | 15.9 ms / 0.0% | 13.2 ms / 0.0% |

**Where the frames went at the heaviest offered rate**

| system | offered rate (samples/s) | discarded by the sink | never delivered by the system |
| --- | --- | --- | --- |
| `etcd` | 200 | 1.2% | 0.0% |
| `kafka` | 200 | 0.0% | 0.0% |
| `nats-core` | 200 | 0.0% | 0.0% |
| `nats-js` | 200 | 0.0% | 0.0% |
| `redis` | 200 | 0.0% | 0.0% |

**How often each check passed** (deciding occurrences only)

| system | conservation | no_system_loss | ordering | freshness_sla | latency_sla | recovery | view_consistency | fold_liveness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `etcd` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `kafka` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `nats-core` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `nats-js` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `redis` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |

## overload

120 runs · PASS 120

| system | runs | verdict | worst p95 staleness (ms) | worst loss | unexplained frames | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `etcd` | 24 | PASS 24 | 3195.9 | 36.3% | 0 | — |
| `kafka` | 24 | PASS 24 | 10004.0 | 74.5% | 830 | — |
| `nats-core` | 24 | PASS 24 | 845.7 | 74.5% | 0 | — |
| `nats-js` | 24 | PASS 24 | 846.8 | 74.5% | 0 | — |
| `redis` | 24 | PASS 24 | 11412.2 | 74.5% | 0 | — |

**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)

| policy | `etcd` | `kafka` | `nats-core` | `nats-js` | `redis` |
| --- | --- | --- | --- | --- | --- |
| drop-oldest | 17.9 ms / 35.1% | 21.4 ms / 74.5% | 19.7 ms / 74.5% | 20.3 ms / 74.5% | 19.8 ms / 74.5% |
| drop-newest | 21.0 ms / 36.3% | 21.0 ms / 74.5% | 19.9 ms / 74.5% | 20.7 ms / 74.5% | 19.6 ms / 74.5% |
| block | 3195.9 ms / 0.0% | 10004.0 ms / 12.9% | 19.5 ms / 0.0% | 156.2 ms / 0.0% | 11412.2 ms / 0.0% |
| capped-growth | 884.9 ms / 24.3% | 848.1 ms / 68.4% | 845.7 ms / 68.4% | 846.8 ms / 68.4% | 846.9 ms / 68.4% |

**Where the frames went at the heaviest offered rate**

| system | offered rate (samples/s) | discarded by the sink | never delivered by the system |
| --- | --- | --- | --- |
| `etcd` | 1600 | 36.3% | 0.0% |
| `kafka` | 1600 | 74.5% | 12.9% |
| `nats-core` | 1600 | 74.5% | 0.0% |
| `nats-js` | 1600 | 74.5% | 0.0% |
| `redis` | 1600 | 74.5% | 0.0% |

**How often each check passed** (deciding occurrences only)

| system | conservation | no_system_loss | ordering | freshness_sla | latency_sla | recovery | view_consistency | fold_liveness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `etcd` | 24/24 | 24/24 | 24/24 | 12/24 | 20/24 | 16/24 | 24/24 | 24/24 |
| `kafka` | 24/24 | 22/22 | 24/24 | 16/24 | 20/24 | 20/24 | 24/24 | 24/24 |
| `nats-core` | 24/24 | 24/24 | 24/24 | 20/24 | 24/24 | 24/24 | 24/24 | 24/24 |
| `nats-js` | 24/24 | 24/24 | 24/24 | 16/24 | 24/24 | 21/24 | 24/24 | 24/24 |
| `redis` | 24/24 | 22/22 | 24/24 | 16/24 | 20/24 | 20/24 | 24/24 | 24/24 |

## mutation

14 runs · FAIL 12 · PASS 2

| system | runs | verdict | worst p95 staleness (ms) | worst loss | unexplained frames | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `loopback-delay` | 1 | FAIL 1 | 316.5 | 22.8% | 0 | freshness_sla×1, latency_sla×1, recovery×1 |
| `loopback-duplicate` | 1 | FAIL 1 | 11.5 | 22.7% | -15 | ordering×1 |
| `loopback-healthy` | 1 | PASS 1 | 18.6 | 23.0% | 0 | — |
| `loopback-outage` | 1 | FAIL 1 | 12.8 | 26.9% | 60 | no_system_loss×1 |
| `loopback-reorder` | 1 | FAIL 1 | 28.2 | 49.8% | 0 | latency_sla×1, ordering×1 |
| `loopback-silent_drop` | 1 | FAIL 1 | 18.1 | 23.7% | 31 | no_system_loss×1 |
| `loopback-stale_view` | 1 | FAIL 1 | 16.8 | 23.0% | 0 | view_consistency×1 |
| `redis-delay` | 1 | FAIL 1 | 314.9 | 22.8% | 0 | freshness_sla×1, latency_sla×1, recovery×1 |
| `redis-duplicate` | 1 | FAIL 1 | 19.8 | 22.7% | -15 | ordering×1 |
| `redis-healthy` | 1 | PASS 1 | 13.2 | 23.0% | 0 | — |
| `redis-outage` | 1 | FAIL 1 | 13.1 | 26.9% | 60 | no_system_loss×1 |
| `redis-reorder` | 1 | FAIL 1 | 27.2 | 49.8% | 0 | latency_sla×1, ordering×1 |
| `redis-silent_drop` | 1 | FAIL 1 | 12.8 | 23.7% | 31 | no_system_loss×1 |
| `redis-stale_view` | 1 | FAIL 1 | 11.9 | 23.0% | 0 | view_consistency×1 |

**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)

| policy | `loopback-delay` | `loopback-duplicate` | `loopback-healthy` | `loopback-outage` | `loopback-reorder` | `loopback-silent_drop` | `loopback-stale_view` | `redis-delay` | `redis-duplicate` | `redis-healthy` | `redis-outage` | `redis-reorder` | `redis-silent_drop` | `redis-stale_view` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| drop-oldest | 316.5 ms / 22.8% | 11.5 ms / 22.7% | 18.6 ms / 23.0% | 12.8 ms / 26.9% | 28.2 ms / 49.8% | 18.1 ms / 23.7% | 16.8 ms / 23.0% | 314.9 ms / 22.8% | 19.8 ms / 22.7% | 13.2 ms / 23.0% | 13.1 ms / 26.9% | 27.2 ms / 49.8% | 12.8 ms / 23.7% | 11.9 ms / 23.0% |
| drop-newest | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| block | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| capped-growth | — | — | — | — | — | — | — | — | — | — | — | — | — | — |

**Where the frames went at the heaviest offered rate**

| system | offered rate (samples/s) | discarded by the sink | never delivered by the system |
| --- | --- | --- | --- |
| `loopback-delay` | 200 | 22.8% | 0.0% |
| `loopback-duplicate` | 200 | 23.7% | -1.0% |
| `loopback-healthy` | 200 | 23.0% | 0.0% |
| `loopback-outage` | 200 | 23.0% | 3.8% |
| `loopback-reorder` | 200 | 49.8% | 0.0% |
| `loopback-silent_drop` | 200 | 21.7% | 2.0% |
| `loopback-stale_view` | 200 | 23.0% | 0.0% |
| `redis-delay` | 200 | 22.8% | 0.0% |
| `redis-duplicate` | 200 | 23.7% | -1.0% |
| `redis-healthy` | 200 | 23.0% | 0.0% |
| `redis-outage` | 200 | 23.0% | 3.8% |
| `redis-reorder` | 200 | 49.8% | 0.0% |
| `redis-silent_drop` | 200 | 21.7% | 2.0% |
| `redis-stale_view` | 200 | 23.0% | 0.0% |

**How often each check passed** (deciding occurrences only)

| system | conservation | no_system_loss | ordering | freshness_sla | latency_sla | recovery | view_consistency | fold_liveness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `loopback-delay` | 1/1 | 1/1 | 1/1 | 0/1 | 0/1 | 0/1 | 1/1 | 1/1 |
| `loopback-duplicate` | 1/1 | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `loopback-healthy` | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `loopback-outage` | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `loopback-reorder` | 1/1 | 1/1 | 0/1 | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 |
| `loopback-silent_drop` | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `loopback-stale_view` | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 0/1 | 1/1 |
| `redis-delay` | 1/1 | 1/1 | 1/1 | 0/1 | 0/1 | 0/1 | 1/1 | 1/1 |
| `redis-duplicate` | 1/1 | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `redis-healthy` | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `redis-outage` | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `redis-reorder` | 1/1 | 1/1 | 0/1 | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 |
| `redis-silent_drop` | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `redis-stale_view` | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 0/1 | 1/1 |

**Failing runs** (showing 12 of 12, failures per system in the first table)

12 of these 12 are planted faults from the mutation campaign: the run is meant to fail, and the loss shown for them is the bursty baseline load, not the fault.

| system | policy | cap | rate | p95 (ms) | loss | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `loopback-silent_drop` | drop_oldest | c8 | 200 | 18.1 | 23.7% | no_system_loss |
| `loopback-duplicate` | drop_oldest | c8 | 200 | 11.5 | 22.7% | ordering |
| `loopback-reorder` | drop_oldest | c8 | 200 | 28.2 | 49.8% | ordering, latency_sla |
| `loopback-delay` | drop_oldest | c8 | 200 | 316.5 | 22.8% | freshness_sla, latency_sla, recovery |
| `loopback-outage` | drop_oldest | c8 | 200 | 12.8 | 26.9% | no_system_loss |
| `loopback-stale_view` | drop_oldest | c8 | 200 | 16.8 | 23.0% | view_consistency |
| `redis-silent_drop` | drop_oldest | c8 | 200 | 12.8 | 23.7% | no_system_loss |
| `redis-duplicate` | drop_oldest | c8 | 200 | 19.8 | 22.7% | ordering |
| `redis-reorder` | drop_oldest | c8 | 200 | 27.2 | 49.8% | ordering, latency_sla |
| `redis-delay` | drop_oldest | c8 | 200 | 314.9 | 22.8% | freshness_sla, latency_sla, recovery |
| `redis-outage` | drop_oldest | c8 | 200 | 13.1 | 26.9% | no_system_loss |
| `redis-stale_view` | drop_oldest | c8 | 200 | 11.9 | 23.0% | view_consistency |

## extended

96 runs · PASS 96

| system | runs | verdict | worst p95 staleness (ms) | worst loss | unexplained frames | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `amqp` | 16 | PASS 16 | 19.1 | 0.0% | 0 | — |
| `flink` | 16 | PASS 16 | 21.0 | 0.0% | 0 | — |
| `mqtt-qos0` | 16 | PASS 16 | 18.7 | 0.0% | 0 | — |
| `mqtt-qos1` | 16 | PASS 16 | 39.2 | 4.8% | 0 | — |
| `rocketmq` | 16 | PASS 16 | 21.1 | 0.0% | 0 | — |
| `spark` | 16 | PASS 16 | 224.8 | 73.0% | 0 | — |

**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)

| policy | `amqp` | `flink` | `mqtt-qos0` | `mqtt-qos1` | `rocketmq` | `spark` |
| --- | --- | --- | --- | --- | --- | --- |
| drop-oldest | 15.2 ms / 0.0% | 20.1 ms / 0.0% | 16.9 ms / 0.0% | 36.0 ms / 4.8% | 19.4 ms / 0.0% | 204.8 ms / 72.7% |
| drop-newest | 18.4 ms / 0.0% | 20.8 ms / 0.0% | 17.5 ms / 0.0% | 24.9 ms / 3.1% | 20.8 ms / 0.0% | 224.8 ms / 73.0% |
| block | 14.8 ms / 0.0% | 17.6 ms / 0.0% | 18.7 ms / 0.0% | 34.9 ms / 0.0% | 21.1 ms / 0.0% | 219.0 ms / 0.0% |
| capped-growth | 19.1 ms / 0.0% | 21.0 ms / 0.0% | 16.7 ms / 0.0% | 39.2 ms / 0.0% | 15.4 ms / 0.0% | 223.9 ms / 0.0% |

**Where the frames went at the heaviest offered rate**

| system | offered rate (samples/s) | discarded by the sink | never delivered by the system |
| --- | --- | --- | --- |
| `amqp` | 200 | 0.0% | 0.0% |
| `flink` | 200 | 0.0% | 0.0% |
| `mqtt-qos0` | 200 | 0.0% | 0.0% |
| `mqtt-qos1` | 200 | 4.8% | 0.0% |
| `rocketmq` | 200 | 0.0% | 0.0% |
| `spark` | 200 | 73.0% | 0.0% |

**How often each check passed** (deciding occurrences only)

| system | conservation | no_system_loss | ordering | freshness_sla | latency_sla | recovery | view_consistency | fold_liveness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `amqp` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `flink` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `mqtt-qos0` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `mqtt-qos1` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `rocketmq` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |
| `spark` | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 | 16/16 |

## extended-overload

72 runs · FAIL 4 · PASS 68

| system | runs | verdict | worst p95 staleness (ms) | worst loss | unexplained frames | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `amqp` | 12 | PASS 12 | 15004.7 | 74.7% | 1214 | — |
| `flink` | 12 | PASS 12 | 11428.4 | 74.7% | 3230 | — |
| `mqtt-qos0` | 12 | FAIL 1 / PASS 11 | 14976.7 | 74.7% | 1222 | conservation×1 |
| `mqtt-qos1` | 12 | FAIL 1 / PASS 11 | 14982.6 | 85.7% | 1230 | conservation×1 |
| `rocketmq` | 12 | FAIL 2 / PASS 10 | 11414.4 | 74.7% | 3222 | conservation×1, no_system_loss×1 |
| `spark` | 12 | PASS 12 | 11439.9 | 96.0% | 3246 | — |

**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)

| policy | `amqp` | `flink` | `mqtt-qos0` | `mqtt-qos1` | `rocketmq` | `spark` |
| --- | --- | --- | --- | --- | --- | --- |
| drop-oldest | 12.7 ms / 74.7% | 21.2 ms / 74.7% | 12.9 ms / 74.7% | 34.4 ms / 85.6% | 18.8 ms / 74.6% | 215.9 ms / 96.0% |
| drop-newest | 18.6 ms / 74.7% | 20.5 ms / 74.7% | 19.4 ms / 74.7% | 59.0 ms / 85.7% | 20.7 ms / 74.7% | 241.9 ms / 95.5% |
| block | 15004.7 ms / 12.6% | 11428.4 ms / 33.5% | 14976.7 ms / 12.8% | 14982.6 ms / 12.8% | 11414.4 ms / 33.5% | 11439.9 ms / 33.7% |
| capped-growth | 796.0 ms / 70.6% | 797.1 ms / 70.6% | 796.1 ms / 70.6% | 813.1 ms / 70.6% | 798.1 ms / 70.6% | 937.7 ms / 70.4% |

**Where the frames went at the heaviest offered rate**

| system | offered rate (samples/s) | discarded by the sink | never delivered by the system |
| --- | --- | --- | --- |
| `amqp` | 1600 | 74.7% | 12.6% |
| `flink` | 1600 | 74.7% | 33.5% |
| `mqtt-qos0` | 1600 | 74.7% | 12.7% |
| `mqtt-qos1` | 1600 | 85.7% | 12.8% |
| `rocketmq` | 1600 | 74.7% | 33.4% |
| `spark` | 1600 | 96.0% | 33.7% |

**How often each check passed** (deciding occurrences only)

| system | conservation | no_system_loss | ordering | freshness_sla | latency_sla | recovery | view_consistency | fold_liveness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `amqp` | 12/12 | 11/11 | 12/12 | 8/12 | 10/12 | 10/12 | 12/12 | 12/12 |
| `flink` | 12/12 | 11/11 | 12/12 | 8/12 | 10/12 | 10/12 | 12/12 | 12/12 |
| `mqtt-qos0` | 11/12 | 11/12 | 12/12 | 8/12 | 12/12 | 10/12 | 12/12 | 12/12 |
| `mqtt-qos1` | 11/12 | 11/11 | 12/12 | 3/12 | 12/12 | 10/12 | 12/12 | 12/12 |
| `rocketmq` | 11/12 | 10/11 | 12/12 | 8/12 | 12/12 | 10/12 | 12/12 | 12/12 |
| `spark` | 12/12 | 11/11 | 12/12 | 8/12 | 10/12 | 10/12 | 12/12 | 12/12 |

**Failing runs** (showing 4 of 4, failures per system in the first table)

| system | policy | cap | rate | p95 (ms) | loss | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `mqtt-qos1` | block | c8 | 1600 | 14982.6 | 12.8% | conservation |
| `mqtt-qos0` | block | c8 | 1600 | 14976.7 | 12.8% | conservation |
| `rocketmq` | drop_oldest | c8 | 1600 | 18.1 | 74.6% | no_system_loss |
| `rocketmq` | block | c8 | 1600 | 11414.4 | 33.5% | conservation |

## extended-mutation

5 runs · FAIL 5

| system | runs | verdict | worst p95 staleness (ms) | worst loss | unexplained frames | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `amqp-silent_drop` | 1 | FAIL 1 | 17.4 | 23.6% | 31 | no_system_loss×1 |
| `flink-reorder` | 1 | FAIL 1 | 27.8 | 49.8% | 0 | latency_sla×1, ordering×1 |
| `mqtt-duplicate` | 1 | FAIL 1 | 24.6 | 46.6% | -15 | ordering×1 |
| `rocketmq-delay` | 1 | FAIL 1 | 322.1 | 22.8% | 0 | freshness_sla×1, latency_sla×1, recovery×1 |
| `spark-silent_drop` | 1 | FAIL 1 | 207.3 | 78.1% | 31 | no_system_loss×1 |

**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)

| policy | `amqp-silent_drop` | `flink-reorder` | `mqtt-duplicate` | `rocketmq-delay` | `spark-silent_drop` |
| --- | --- | --- | --- | --- | --- |
| drop-oldest | 17.4 ms / 23.6% | 27.8 ms / 49.8% | 24.6 ms / 46.6% | 322.1 ms / 22.8% | 207.3 ms / 78.1% |
| drop-newest | — | — | — | — | — |
| block | — | — | — | — | — |
| capped-growth | — | — | — | — | — |

**Where the frames went at the heaviest offered rate**

| system | offered rate (samples/s) | discarded by the sink | never delivered by the system |
| --- | --- | --- | --- |
| `amqp-silent_drop` | 200 | 21.6% | 2.0% |
| `flink-reorder` | 200 | 49.8% | 0.0% |
| `mqtt-duplicate` | 200 | 47.6% | -1.0% |
| `rocketmq-delay` | 200 | 22.8% | 0.0% |
| `spark-silent_drop` | 200 | 76.1% | 2.0% |

**How often each check passed** (deciding occurrences only)

| system | conservation | no_system_loss | ordering | freshness_sla | latency_sla | recovery | view_consistency | fold_liveness |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `amqp-silent_drop` | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `flink-reorder` | 1/1 | 1/1 | 0/1 | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 |
| `mqtt-duplicate` | 1/1 | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| `rocketmq-delay` | 1/1 | 1/1 | 1/1 | 0/1 | 0/1 | 0/1 | 1/1 | 1/1 |
| `spark-silent_drop` | 1/1 | 0/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |

**Failing runs** (showing 5 of 5, failures per system in the first table)

5 of these 5 are planted faults from the mutation campaign: the run is meant to fail, and the loss shown for them is the bursty baseline load, not the fault.

| system | policy | cap | rate | p95 (ms) | loss | checks that fired |
| --- | --- | --- | --- | --- | --- | --- |
| `amqp-silent_drop` | drop_oldest | c8 | 200 | 17.4 | 23.6% | no_system_loss |
| `mqtt-duplicate` | drop_oldest | c8 | 200 | 24.6 | 46.6% | ordering |
| `rocketmq-delay` | drop_oldest | c8 | 200 | 322.1 | 22.8% | freshness_sla, latency_sla, recovery |
| `spark-silent_drop` | drop_oldest | c8 | 200 | 207.3 | 78.1% | no_system_loss |
| `flink-reorder` | drop_oldest | c8 | 200 | 27.8 | 49.8% | ordering, latency_sla |

## Planted faults

A mutant breaks exactly one property on top of a real adapter, so a check that fires can only be explained by the planted fault. *Detected* counts runs with at least one failing deciding check.

| fault | runs | detected | checks that fired |
| --- | --- | --- | --- |
| `amqp-silent_drop` | 1 | 1/1 | no_system_loss×1 |
| `flink-reorder` | 1 | 1/1 | latency_sla×1, ordering×1 |
| `loopback-delay` | 1 | 1/1 | freshness_sla×1, latency_sla×1, recovery×1 |
| `loopback-duplicate` | 1 | 1/1 | ordering×1 |
| `loopback-outage` | 1 | 1/1 | no_system_loss×1 |
| `loopback-reorder` | 1 | 1/1 | latency_sla×1, ordering×1 |
| `loopback-silent_drop` | 1 | 1/1 | no_system_loss×1 |
| `loopback-stale_view` | 1 | 1/1 | view_consistency×1 |
| `mqtt-duplicate` | 1 | 1/1 | ordering×1 |
| `redis-delay` | 1 | 1/1 | freshness_sla×1, latency_sla×1, recovery×1 |
| `redis-duplicate` | 1 | 1/1 | ordering×1 |
| `redis-outage` | 1 | 1/1 | no_system_loss×1 |
| `redis-reorder` | 1 | 1/1 | latency_sla×1, ordering×1 |
| `redis-silent_drop` | 1 | 1/1 | no_system_loss×1 |
| `redis-stale_view` | 1 | 1/1 | view_consistency×1 |
| `rocketmq-delay` | 1 | 1/1 | freshness_sla×1, latency_sla×1, recovery×1 |
| `spark-silent_drop` | 1 | 1/1 | no_system_loss×1 |

**Specificity.** 366 of 370 unmutated runs stayed green (1.1% false-alarm rate).

Checks that fired on an unmutated run: `conservation` ×3, `no_system_loss` ×1. These are the configurations where the contract, not the system, is what failed.

## Figures

**p95 staleness against offered rate, per admission policy**

![p95 staleness against offered rate, per admission policy](figures/staleness_vs_rate.png)

**where the frames went, heaviest offered rate per system**

![where the frames went, heaviest offered rate per system](figures/loss_split.png)

**planted faults and the checks that caught them**

![planted faults and the checks that caught them](figures/detection.png)

## Reproducing

Every number above comes from one JSON record per run. To rebuild the report from records already on disk:

```bash
svprobe report --runs runs/contract runs/overload runs/mutation --out report/
```

To re-run one cell of the matrix:

```bash
svprobe run --sut kafka --address <host:port> --rate 200 --duration 6 --capacity 8 --policy drop_oldest
```
