"""Recordings are recognised from the file, and a run can replay them."""

from __future__ import annotations

import json
import os
import struct

from streamviz_probe.cli import main
from streamviz_probe.datasets import open_recording, recognize
from streamviz_probe.runner import run
from streamviz_probe.spec import LoadSpec, RunSpec, SinkSpec


def _write_npy(path, rows):
    header = "{'descr': '<f4', 'fortran_order': False, 'shape': (%d, %d), }" % (len(rows), len(rows[0]))
    header_bytes = header.encode("latin1")
    pad = 16 - ((10 + len(header_bytes)) % 16)
    header_bytes += b" " * pad + b"\n"
    with open(path, "wb") as f:
        f.write(b"\x93NUMPY")
        f.write(struct.pack("BBH", 1, 0, len(header_bytes)))
        f.write(header_bytes)
        for row in rows:
            f.write(struct.pack("<" + "f" * len(row), *row))


def _write_wfdb(prefix, samples):
    hea = prefix + ".hea"
    dat = prefix + ".dat"
    with open(dat, "wb") as f:
        for row in samples:
            for value in row:
                f.write(struct.pack("<h", int(value)))
    with open(hea, "w", encoding="ascii") as f:
        f.write(f"toy {len(samples[0])} 100 {len(samples)}\n")
        for i in range(len(samples[0])):
            f.write(f"{os.path.basename(prefix)}.dat 16 1 16 0 0 0 0 ch{i}\n")


def _write_edf(path, rows):
    ns = len(rows[0])
    n_records = len(rows)

    def put(text, width):
        raw = str(text).encode("ascii")
        return raw + b" " * (width - len(raw))

    header = b"".join([
        put("0", 8), put("x", 80), put("x", 80), put("01.01.01", 8), put("00.00.00", 8),
        put(256 + ns * 256, 8), put("", 44), put(n_records, 8), put(1, 8), put(ns, 4),
    ])
    labels = b"".join(put(f"ch{i}", 16) for i in range(ns))
    transducers = b" " * (80 * ns)
    dims = b"".join(put("uV", 8) for _ in range(ns))
    phys_min = b"".join(put("-100", 8) for _ in range(ns))
    phys_max = b"".join(put("100", 8) for _ in range(ns))
    dig_min = b"".join(put("-100", 8) for _ in range(ns))
    dig_max = b"".join(put("100", 8) for _ in range(ns))
    pre = b" " * (80 * ns)
    samples = b"".join(put("1", 8) for _ in range(ns))
    reserved = b" " * (32 * ns)
    with open(path, "wb") as f:
        f.write(header + labels + transducers + dims + phys_min + phys_max
                + dig_min + dig_max + pre + samples + reserved)
        for row in rows:
            for value in row:
                f.write(struct.pack("<h", int(value)))


def test_csv_is_recognised_and_time_column_is_dropped(tmp_path):
    path = tmp_path / "rig.csv"
    path.write_text("time,ax,ay\n0.0,1.5,2.5\n0.1,1.6,2.6\n0.2,1.7,2.7\n", encoding="utf-8")
    info = recognize(str(path))
    assert info.format == "delimited"
    assert info.columns == ["ax", "ay"]
    assert info.time_column == "time"
    assert info.preview[0] == [1.5, 2.5]


def test_delimiter_and_columns_can_be_overridden(tmp_path):
    path = tmp_path / "pam.dat"
    path.write_text("1 9 8 7\n2 6 5 4\n", encoding="utf-8")
    info = recognize(str(path), "delimited", {"delimiter": " ", "columns": "1,3", "header": False})
    assert info.columns == ["c1", "c3"]
    rec = open_recording(str(path), "delimited", {"delimiter": " ", "columns": "1,3", "header": False})
    assert rec.next_row() == [9.0, 7.0]


def test_jsonl_npy_wfdb_and_edf_are_recognised(tmp_path):
    jsonl = tmp_path / "rows.jsonl"
    jsonl.write_text('{"ax": 1, "ay": 2}\n{"ax": 3, "ay": 4}\n', encoding="utf-8")
    assert recognize(str(jsonl)).format == "jsonl"
    assert recognize(str(jsonl)).channels == 2

    npy = tmp_path / "strain.npy"
    _write_npy(str(npy), [(0.1, 0.2), (0.3, 0.4)])
    info = recognize(str(npy))
    assert info.format == "npy"
    assert info.channels == 2
    assert info.rows == 2

    prefix = str(tmp_path / "100")
    _write_wfdb(prefix, [(10, 20), (11, 21), (12, 22)])
    wfdb = recognize(prefix + ".hea")
    assert wfdb.format == "wfdb"
    assert wfdb.sample_rate_hz == 100
    assert open_recording(prefix + ".dat").next_row() == [10.0, 20.0]
    named = recognize(prefix + ".hea", "wfdb", {"columns": "ch1"})
    assert named.columns == ["ch1"]
    assert open_recording(prefix + ".hea", "wfdb", {"columns": "ch1"}).next_row() == [20.0]

    edf = tmp_path / "sleep.edf"
    _write_edf(str(edf), [(1, 2), (3, 4)])
    info = recognize(str(edf))
    assert info.format == "edf"
    assert info.columns == ["ch0", "ch1"]
    assert open_recording(str(edf)).next_row() == [1.0, 2.0]


def test_loopback_run_replays_a_recording(tmp_path):
    path = tmp_path / "rig.csv"
    path.write_text("ax,ay\n1,2\n3,4\n5,6\n", encoding="utf-8")
    spec = RunSpec(
        sut="loopback",
        load=LoadSpec(duration_s=1.0, rate=50.0, dataset_path=str(path)),
        sink=SinkSpec(capacity=8, policy="drop_oldest", tick_s=0.02),
        enforce_sla=False,
    )
    record = run(spec, settle_s=0.3)
    assert record["status"] == "ok"
    assert record["load"]["dataset"]["format"] == "delimited"
    assert record["load"]["dataset"]["channels"] == 2
    assert record["load"]["dataset"]["payload_bytes"] == 8
    assert record["metrics"]["produced"] > 0
    conservation = next(c for c in record["checks"] if c["name"] == "conservation")
    assert conservation["passed"]


def test_wrong_format_reports_a_dataset_error(tmp_path):
    path = tmp_path / "rig.csv"
    path.write_text("ax,ay\n1,2\n3,4\n", encoding="utf-8")
    try:
        recognize(str(path), "wfdb")
    except Exception as exc:
        assert type(exc).__name__ == "DatasetError"
        assert "WFDB" in str(exc)
    else:
        raise AssertionError("a CSV file must not be accepted as WFDB")
    spaced = tmp_path / "skab.csv"
    spaced.write_text("datetime;Volume Flow RateRMS\n0;1\n", encoding="utf-8")
    try:
        recognize(str(spaced), "wfdb")
    except Exception as exc:
        assert type(exc).__name__ == "DatasetError"
        assert "wfdb" in str(exc)
    else:
        raise AssertionError("a CSV header with spaces must not be accepted as WFDB")


def test_inspect_command(tmp_path, capsys):
    path = tmp_path / "one.csv"
    path.write_text("v\n1\n2\n", encoding="utf-8")
    assert main(["inspect", str(path)]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["format"] == "delimited"
    assert info["channels"] == 1
