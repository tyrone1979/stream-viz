import time

import pytest

from streamviz_probe import wire
from streamviz_probe.sink import BoundedSink
from streamviz_probe.spec import SinkSpec


def _frame(seq, ch=0, ts=None, payload=b""):
    return wire.encode(seq, ch, ts if ts is not None else time.time(), payload)


def _drain(sink, wait=0.3):
    time.sleep(wait)
    return sink.stop()


def test_drop_newest_refuses_new_arrivals():
    sink = BoundedSink(SinkSpec(capacity=2, policy="drop_newest", tick_s=0.05))
    sink._stop.set()  # no fold loop: exercise admission only
    assert sink.push(_frame(0), time.time())
    assert sink.push(_frame(1), time.time())
    assert not sink.push(_frame(2), time.time())
    assert sink.c.dropped_fifo == 1
    assert sink.c.admitted == 2


def test_drop_oldest_evicts_head():
    sink = BoundedSink(SinkSpec(capacity=2, policy="drop_oldest", tick_s=0.05))
    sink._stop.set()
    for i in range(5):
        assert sink.push(_frame(i), time.time())
    assert sink.c.admitted == 5
    assert sink.c.dropped_fifo == 3
    assert sink.qsize() == 2


def test_unbounded_grows_then_hard_caps():
    sink = BoundedSink(SinkSpec(capacity=2, policy="unbounded", tick_s=0.05, growth_factor=3))
    sink._stop.set()
    for i in range(8):
        sink.push(_frame(i), time.time())
    assert sink.c.dropped_hardcap == 2  # limit is 6
    assert sink.qsize() == 6


def test_block_times_out_and_drops():
    sink = BoundedSink(SinkSpec(capacity=1, policy="block", tick_s=0.05, block_timeout_s=0.1))
    sink._stop.set()
    sink.push(_frame(0), time.time())
    t0 = time.time()
    assert not sink.push(_frame(1), time.time())
    assert time.time() - t0 >= 0.09
    assert sink.c.dropped_block_timeout == 1


def test_malformed_frame_is_counted_not_admitted():
    sink = BoundedSink(SinkSpec(capacity=4, policy="drop_newest", tick_s=0.05))
    sink._stop.set()
    assert not sink.push(b"\x00\x01", time.time())
    assert sink.c.malformed == 1
    assert sink.c.admitted == 0


def test_fold_records_staleness_and_view():
    sink = BoundedSink(SinkSpec(capacity=8, policy="drop_oldest", tick_s=0.02))
    sink.start()
    now = time.time()
    for seq in range(4):
        sink.push(_frame(seq, ch=seq % 2, ts=now - 0.05), time.time())
    res = _drain(sink)
    assert res.counters["folded"] == 4
    assert res.staleness_ms and all(v >= 40 for v in res.staleness_ms)
    assert res.view_seq == {0: 2, 1: 3}


def test_fold_batch_caps_each_fold_below_queue_depth():
    sink = BoundedSink(SinkSpec(capacity=64, policy="drop_oldest", tick_s=0.05, fold_batch=4))
    for seq in range(40):
        sink.push(_frame(seq), time.time())
    sink.start()
    time.sleep(0.12)
    sink._stop.set()
    res = sink.stop(drain=False)
    assert res.fold_size and max(res.fold_size) == 4


def test_fold_batch_defaults_to_queue_depth():
    assert SinkSpec(capacity=64).per_tick == 64
    assert SinkSpec(capacity=64, fold_batch=8).per_tick == 8


def test_duplicates_and_reordering_are_counted():
    sink = BoundedSink(SinkSpec(capacity=32, policy="drop_newest", tick_s=0.05))
    sink._stop.set()
    sink.push(_frame(5), time.time())
    sink.push(_frame(5), time.time())
    sink.push(_frame(3), time.time())
    assert sink.c.duplicate_deliveries == 1
    assert sink.c.out_of_order == 1
