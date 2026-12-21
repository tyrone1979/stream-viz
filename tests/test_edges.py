import json
import time

from streamviz_probe import campaign, checks, wire
from streamviz_probe.adapters.loopback import LoopbackSource
from streamviz_probe.loadgen import LoadGenerator
from streamviz_probe.mutants import Outage
from streamviz_probe.runner import _thin, run
from streamviz_probe.sink import BoundedSink
from streamviz_probe.spec import LoadSpec, RunSpec, SinkSpec


def _spec(**kw):
    base = dict(sut="loopback", load=LoadSpec(duration_s=1.5, rate=300.0, burst_factor=1.0),
                sink=SinkSpec(capacity=8, policy="drop_oldest", tick_s=0.02))
    base.update(kw)
    return RunSpec(**base)


def test_hand_written_runs_have_no_burst_unless_asked():
    cfg = {"runs": [{"sut": "loopback", "load": {"duration_s": 1, "rate": 100}},
                    {"sut": "loopback", "load": {"duration_s": 1, "rate": 100, "burst_factor": 3}}]}
    plain, bursty = campaign.build_specs(cfg)
    assert plain.load.burst_factor == 1.0
    assert bursty.load.burst_factor == 3.0


def test_shipped_mutation_campaigns_keep_their_burst():
    for path in ("campaigns/mutation.json", "campaigns/extended-mutation.json"):
        with open(path, encoding="utf-8") as fh:
            specs = campaign.build_specs(json.load(fh))
        assert specs and all(s.load.burst_factor == 3.0 for s in specs), path


def test_thinning_spans_the_whole_run():
    assert _thin([1.0, 2.0], 5) == [1.0, 2.0]
    kept = _thin([float(i) for i in range(1000)], 10)
    assert len(kept) == 10 and kept[0] == 0.0 and kept[-1] >= 900.0


def test_duplicates_are_not_counted_against_system_loss():
    rec = run(_spec(sut="loopback+duplicate"))
    acc = checks.accounting(rec)
    assert acc["duplicates"] > 0 and acc["system_loss"] == 0
    fired = {c["name"] for c in rec["checks"] if not c["passed"]}
    assert fired == {"ordering"}


def test_a_frame_offered_after_stop_is_accounted():
    sink = BoundedSink(SinkSpec(capacity=4, policy="block", tick_s=0.02))
    sink.start()
    for seq in range(3):
        sink.push(wire.encode(seq, 0, time.time()), time.time())
    time.sleep(0.1)
    res = sink.stop()
    assert sink.push(wire.encode(3, 0, time.time()), time.time()) is False
    c = sink.c.as_dict()
    lost = (c["dropped_fifo"] + c["dropped_hardcap"] + c["dropped_block_timeout"]
            + c["shutdown_discards"] + c["residual"])
    assert c["offered"] == c["folded"] + lost + c["malformed"] == 4
    assert res.counters["folded"] == 3


def test_tick_is_measured_not_nominal():
    rec = run(_spec())
    ticks = rec["sink"]["tick_end_s"]
    mean_gap = (ticks[-1] - ticks[0]) / (len(ticks) - 1)
    assert abs(rec["sink"]["tick_measured_s"] - mean_gap) < 1e-3
    assert rec["sink"]["tick_measured_s"] >= 0.02


class _SlowSource:
    def __init__(self):
        self.sent: list[float] = []

    def publish(self, batch):
        time.sleep(0.01)
        self.sent.extend([time.time()] * len(batch))


def test_a_generator_that_fell_behind_does_not_flood_the_tail():
    src = _SlowSource()
    load = LoadSpec(duration_s=0.3, rate=100000.0, burst_factor=1.0, tail_s=0.6, tail_rate=20.0)
    out = LoadGenerator(src, load).run()
    in_tail = [t for t in src.sent if t >= out["t_end"]]
    assert len(in_tail) <= 20


def test_outage_window_is_timed_from_the_first_publish():
    src = Outage("", inner_cls=LoopbackSource, at_s=0.1, length_s=0.1)
    src.open()
    try:
        time.sleep(0.3)
        src.publish([wire.encode(0, 0, time.time())])
        time.sleep(0.15)
        src.publish([wire.encode(1, 0, time.time())])
        assert src.stats()["planted_drops"] == 1
    finally:
        src.close()


def test_loopback_hands_over_everything_it_received_before_close():
    src = LoopbackSource("")
    src.open()
    got = []
    src.start_consume(lambda raw, ts: (time.sleep(0.0005), got.append(raw)))
    for seq in range(500):
        src.publish([wire.encode(seq, 0, time.time())])
    src.close()
    assert len(got) == 500
