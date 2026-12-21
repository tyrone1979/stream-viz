"""Read a real recording and turn each sample into a probe payload.

The probe still stamps its own sequence number, channel and produce time.  The
recording only fills the payload, so loss and staleness stay comparable with a
synthetic run.  A format is recognised from the file itself; every recognised
field can be overridden.

Standard library covers CSV and other delimited text, JSON, JSON Lines, NumPy
``.npy``, WFDB (``.hea`` with ``.dat``) and EDF.  HDF5, MATLAB and miniSEED are
recognised from their magic bytes and read when the optional ``datasets`` extra
is installed.
"""

from __future__ import annotations

import ast
import csv
import json
import math
import os
import struct
from dataclasses import dataclass, field


class DatasetError(ValueError):
    """The file cannot be read with the format that was recognised or requested."""


FORMATS = ("auto", "delimited", "json", "jsonl", "npy", "wfdb", "edf",
           "hdf5", "mat", "mseed")

_TIME_NAMES = {"time", "timestamp", "datetime", "date", "t", "ts", "seconds"}


@dataclass
class RecordingInfo:
    path: str
    format: str
    channels: int
    rows: int | None
    sample_rate_hz: float | None
    columns: list[str] = field(default_factory=list)
    delimiter: str = ""
    has_header: bool = False
    time_column: str = ""
    notes: list[str] = field(default_factory=list)
    preview: list[list[float]] = field(default_factory=list)
    readable: bool = True
    missing: str = ""

    def as_dict(self) -> dict:
        return {
            "path": self.path,
            "format": self.format,
            "channels": self.channels,
            "rows": self.rows,
            "sample_rate_hz": self.sample_rate_hz,
            "columns": list(self.columns),
            "delimiter": self.delimiter,
            "has_header": self.has_header,
            "time_column": self.time_column,
            "notes": list(self.notes),
            "preview": [list(row) for row in self.preview],
            "readable": self.readable,
            "missing": self.missing,
        }


class Recording:
    """A recognised recording, read one multichannel row at a time."""

    def __init__(self, info: RecordingInfo, rows):
        self.info = info
        self._rows = rows
        self._iter = iter(rows)
        self.loops = 0
        self.emitted = 0

    @property
    def channels(self) -> int:
        return self.info.channels

    def next_row(self) -> list[float]:
        try:
            row = next(self._iter)
        except StopIteration:
            self.loops += 1
            self._iter = iter(self._reopen())
            try:
                row = next(self._iter)
            except StopIteration as exc:
                raise DatasetError(f"{self.info.path} contains no samples") from exc
        self.emitted += 1
        return row

    def pack(self, row: list[float]) -> bytes:
        return struct.pack("<" + "f" * len(row), *row)

    def _reopen(self):
        return _open_rows(self.info)

    def summary(self) -> dict:
        out = self.info.as_dict()
        out["emitted"] = self.emitted
        out["loops"] = self.loops
        out["payload_bytes"] = 4 * self.info.channels
        return out


def recognize(path: str, fmt: str = "auto", options: dict | None = None) -> RecordingInfo:
    """Identify ``path`` and return the layout, without requiring a full read."""
    options = dict(options or {})
    path = os.path.abspath(path)
    if not os.path.isfile(path) and not _wfdb_header(path):
        raise DatasetError(f"no such recording: {path}")
    fmt = (fmt or "auto").strip().lower() or "auto"
    if fmt == "auto":
        fmt = _detect(path)
    if fmt not in FORMATS or fmt == "auto":
        raise DatasetError(f"unknown dataset format {fmt!r}")
    try:
        info = _INSPECT[fmt](path, options)
        info.preview = _preview(info, limit=3)
    except DatasetError:
        raise
    except (OSError, ValueError, struct.error, json.JSONDecodeError) as exc:
        raise DatasetError(f"{path} cannot be read as {fmt}: {exc}") from exc
    return info


def open_recording(path: str, fmt: str = "auto", options: dict | None = None) -> Recording:
    info = recognize(path, fmt, options)
    if not info.readable:
        raise DatasetError(info.missing or f"{info.format} cannot be read here")
    if info.channels < 1:
        raise DatasetError(f"{path} has no numeric channel")
    return Recording(info, _open_rows(info))


def _detect(path: str) -> str:
    header = _wfdb_header(path)
    if header:
        return "wfdb"
    with open(path, "rb") as f:
        magic = f.read(16)
    lower = path.lower()
    if magic.startswith(b"\x93NUMPY"):
        return "npy"
    if magic.startswith(b"\x89HDF\r\n\x1a\n"):
        return "hdf5"
    if magic.startswith(b"MATLAB"):
        return "mat"
    if _looks_like_edf(magic, lower):
        return "edf"
    if _looks_like_mseed(path, magic):
        return "mseed"
    if lower.endswith((".jsonl", ".ndjson")):
        return "jsonl"
    if lower.endswith(".json") or magic.lstrip()[:1] in (b"{", b"["):
        return "json"
    if lower.endswith(".npy"):
        return "npy"
    return "delimited"


def _looks_like_edf(magic: bytes, lower: str) -> bool:
    if lower.endswith((".edf", ".bdf")):
        return True
    return len(magic) >= 8 and magic[:8] in (b"0       ", b"\xffBIOSEMI")


def _looks_like_mseed(path: str, magic: bytes) -> bool:
    if path.lower().endswith((".mseed", ".ms", ".miniseed")):
        return True
    # A data-only SEED record has a sequence number and a quality flag in byte 6.
    return len(magic) >= 8 and magic[:6].isdigit() and magic[6:7] in b"DRQM "


def _wfdb_header(path: str) -> str:
    if path.lower().endswith(".hea") and os.path.isfile(path):
        return path
    if path.lower().endswith(".dat"):
        hea = path[:-4] + ".hea"
        if os.path.isfile(hea):
            return hea
    if os.path.isfile(path + ".hea"):
        return path + ".hea"
    return ""


# -- inspectors -------------------------------------------------------------

def _inspect_delimited(path: str, options: dict) -> RecordingInfo:
    delimiter = options.get("delimiter") or _sniff_delimiter(path)
    rows = _read_text_rows(path, delimiter, limit=40)
    if not rows:
        raise DatasetError(f"{path} is empty")
    has_header = _as_bool(options.get("header"), _first_row_is_header(rows[0]))
    header = rows[0] if has_header else [f"c{i}" for i in range(len(rows[0]))]
    body = rows[1:] if has_header else rows
    time_column = str(options.get("time_column") or "")
    if not time_column and has_header:
        time_column = _guess_time_column(header, body)
    columns = _selected_columns(header, body, options.get("columns"), time_column)
    if not columns:
        raise DatasetError(f"{path} has no numeric column")
    rate = _optional_float(options.get("sample_rate_hz"))
    notes = [f"delimiter {delimiter!r}"]
    if time_column:
        notes.append(f"time column {time_column} is not sent as a channel")
    return RecordingInfo(
        path=path, format="delimited", channels=len(columns), rows=None,
        sample_rate_hz=rate, columns=columns, delimiter=delimiter,
        has_header=has_header, time_column=time_column, notes=notes,
    )


def _inspect_json(path: str, options: dict) -> RecordingInfo:
    with open(path, "r", encoding="utf-8") as f:
        doc = json.load(f)
    columns, sample = _json_layout(doc, options)
    return RecordingInfo(
        path=path, format="json", channels=len(columns),
        rows=len(doc) if isinstance(doc, list) else None,
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")),
        columns=columns, notes=[sample] if sample else [],
    )


def _inspect_jsonl(path: str, options: dict) -> RecordingInfo:
    first = None
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                first = json.loads(line)
                break
    if first is None:
        raise DatasetError(f"{path} is empty")
    columns, sample = _json_layout([first], options)
    return RecordingInfo(
        path=path, format="jsonl", channels=len(columns), rows=None,
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")),
        columns=columns, notes=[sample] if sample else [],
    )


def _inspect_npy(path: str, options: dict) -> RecordingInfo:
    meta = _npy_header(path)
    shape = meta["shape"]
    if len(shape) == 1:
        channels = 1
        rows = shape[0]
    elif len(shape) == 2:
        rows, channels = shape
    else:
        raise DatasetError("npy recording must be 1-D or 2-D")
    chosen = _column_indices(options.get("columns"), channels,
                             [f"c{i}" for i in range(channels)])
    return RecordingInfo(
        path=path, format="npy", channels=len(chosen), rows=rows,
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")),
        columns=[f"c{i}" for i in chosen],
        notes=[f"dtype {meta['descr']}"],
    )


def _inspect_wfdb(path: str, options: dict) -> RecordingInfo:
    hea = _wfdb_header(path) or path
    meta = _parse_wfdb(hea)
    chosen = _column_indices(options.get("columns"), meta["nsig"], meta["names"])
    return RecordingInfo(
        path=hea, format="wfdb", channels=len(chosen), rows=meta["nsamp"],
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")) or meta["fs"],
        columns=[meta["names"][i] for i in chosen],
        notes=[f"WFDB format {meta['fmt']}", f"signal file {os.path.basename(meta['dat'])}"],
    )


def _inspect_edf(path: str, options: dict) -> RecordingInfo:
    meta = _parse_edf(path)
    chosen = _column_indices(options.get("columns"), len(meta["labels"]), meta["labels"])
    rate = _optional_float(options.get("sample_rate_hz")) or meta["rates"][0]
    notes = []
    if len(set(meta["rates"])) > 1:
        notes.append("signals with a lower rate are held to the fastest signal")
    rows = None
    if meta["n_records"] >= 0:
        rows = meta["n_records"] * max(meta["samples"])
    return RecordingInfo(
        path=path, format="edf", channels=len(chosen), rows=rows,
        sample_rate_hz=rate, columns=[meta["labels"][i] for i in chosen],
        notes=notes,
    )


def _inspect_hdf5(path: str, options: dict) -> RecordingInfo:
    try:
        import h5py  # noqa: F401
    except ImportError:
        return RecordingInfo(
            path=path, format="hdf5", channels=0, rows=None, sample_rate_hz=None,
            readable=False,
            missing="HDF5 recordings need h5py: pip install \"streamviz-probe[datasets]\"",
        )
    channels, rows, rate, columns, notes = _hdf5_layout(path, options)
    return RecordingInfo(
        path=path, format="hdf5", channels=channels, rows=rows,
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")) or rate,
        columns=columns, notes=notes,
    )


def _inspect_mat(path: str, options: dict) -> RecordingInfo:
    try:
        import scipy.io  # noqa: F401
    except ImportError:
        return RecordingInfo(
            path=path, format="mat", channels=0, rows=None, sample_rate_hz=None,
            readable=False,
            missing="MATLAB recordings need scipy: pip install \"streamviz-probe[datasets]\"",
        )
    channels, rows, columns, notes = _mat_layout(path, options)
    return RecordingInfo(
        path=path, format="mat", channels=channels, rows=rows,
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")),
        columns=columns, notes=notes,
    )


def _inspect_mseed(path: str, options: dict) -> RecordingInfo:
    try:
        import obspy  # noqa: F401
    except ImportError:
        return RecordingInfo(
            path=path, format="mseed", channels=0, rows=None, sample_rate_hz=None,
            readable=False,
            missing="miniSEED recordings need obspy: pip install \"streamviz-probe[datasets]\"",
        )
    channels, rows, rate, columns = _mseed_layout(path)
    chosen = _column_indices(options.get("columns"), channels, columns)
    return RecordingInfo(
        path=path, format="mseed", channels=len(chosen), rows=rows,
        sample_rate_hz=_optional_float(options.get("sample_rate_hz")) or rate,
        columns=[columns[i] for i in chosen],
    )


_INSPECT = {
    "delimited": _inspect_delimited,
    "json": _inspect_json,
    "jsonl": _inspect_jsonl,
    "npy": _inspect_npy,
    "wfdb": _inspect_wfdb,
    "edf": _inspect_edf,
    "hdf5": _inspect_hdf5,
    "mat": _inspect_mat,
    "mseed": _inspect_mseed,
}


def _open_rows(info: RecordingInfo):
    return _READERS[info.format](info)


def _preview(info: RecordingInfo, limit: int) -> list[list[float]]:
    if not info.readable:
        return []
    out = []
    for row in _open_rows(info):
        out.append([round(v, 6) for v in row])
        if len(out) >= limit:
            break
    return out


# -- row readers ------------------------------------------------------------

def _rows_delimited(info: RecordingInfo):
    indices = None
    time_index = None
    with open(info.path, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter=info.delimiter or ",")
        header = None
        for raw in reader:
            if not raw or all(not cell.strip() for cell in raw):
                continue
            if info.has_header and header is None:
                header = [cell.strip() for cell in raw]
                indices = [header.index(name) for name in info.columns]
                if info.time_column and info.time_column in header:
                    time_index = header.index(info.time_column)
                continue
            if indices is None:
                indices = [int(name[1:]) for name in info.columns]
            row = _numeric_row(raw, indices)
            if row is not None:
                yield row
        del time_index


def _rows_json(info: RecordingInfo):
    with open(info.path, "r", encoding="utf-8") as f:
        doc = json.load(f)
    yield from _json_rows(doc, info.columns)


def _rows_jsonl(info: RecordingInfo):
    with open(info.path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            yield from _json_rows([json.loads(line)], info.columns)


def _rows_npy(info: RecordingInfo):
    meta = _npy_header(info.path)
    chosen = [int(name[1:]) for name in info.columns]
    width = _dtype_width(meta["descr"])
    channels = 1 if len(meta["shape"]) == 1 else meta["shape"][1]
    rows = meta["shape"][0]
    unpack = _unpacker(meta["descr"])
    with open(info.path, "rb") as f:
        f.seek(meta["offset"])
        for _ in range(rows):
            raw = f.read(width * channels)
            if len(raw) < width * channels:
                break
            values = [unpack(raw, i * width) for i in range(channels)]
            yield [float(values[i]) for i in chosen]


def _rows_wfdb(info: RecordingInfo):
    meta = _parse_wfdb(info.path)
    chosen = [meta["names"].index(name) for name in info.columns]
    for sample in _wfdb_samples(meta):
        yield [sample[i] for i in chosen]


def _rows_edf(info: RecordingInfo):
    meta = _parse_edf(info.path)
    chosen = [meta["labels"].index(name) for name in info.columns]
    fastest = max(meta["samples"])
    with open(info.path, "rb") as f:
        f.seek(meta["header_bytes"])
        records = meta["n_records"]
        seen = 0
        while records < 0 or seen < records:
            block = []
            for sig, nsamp in enumerate(meta["samples"]):
                raw = f.read(nsamp * 2)
                if len(raw) < nsamp * 2:
                    return
                digital = struct.unpack("<" + "h" * nsamp, raw)
                block.append([_edf_physical(meta, sig, v) for v in digital])
            seen += 1
            for i in range(fastest):
                row = []
                for sig, values in enumerate(block):
                    if len(values) == fastest:
                        row.append(values[i])
                    else:
                        src = min(len(values) - 1, int(i * len(values) / fastest))
                        row.append(values[src])
                yield [row[j] for j in chosen]


def _rows_hdf5(info: RecordingInfo):
    import h5py
    import numpy as np
    with h5py.File(info.path, "r") as f:
        arrays = [np.asarray(f[name]) for name in info.columns]
        if len(arrays) == 1 and arrays[0].ndim == 2:
            data = arrays[0]
            for i in range(data.shape[0]):
                yield [float(v) for v in data[i].reshape(-1)]
            return
        flat = [a.reshape(-1) for a in arrays]
        n = min(len(a) for a in flat)
        for i in range(n):
            yield [float(a[i]) for a in flat]


def _rows_mat(info: RecordingInfo):
    import numpy as np
    arrays = _mat_arrays(info.path, info.columns)
    n = min(a.shape[0] for a in arrays)
    for i in range(n):
        row = []
        for arr in arrays:
            if arr.ndim == 1:
                row.append(float(arr[i]))
            else:
                row.extend(float(v) for v in np.asarray(arr[i]).reshape(-1))
        yield row[:info.channels] if len(row) != info.channels else row


def _rows_mseed(info: RecordingInfo):
    import obspy
    stream = obspy.read(info.path)
    traces = [tr for tr in stream if tr.id in info.columns or tr.stats.channel in info.columns]
    if not traces:
        traces = list(stream)
    n = min(tr.stats.npts for tr in traces)
    for i in range(n):
        yield [float(tr.data[i]) for tr in traces]


_READERS = {
    "delimited": _rows_delimited,
    "json": _rows_json,
    "jsonl": _rows_jsonl,
    "npy": _rows_npy,
    "wfdb": _rows_wfdb,
    "edf": _rows_edf,
    "hdf5": _rows_hdf5,
    "mat": _rows_mat,
    "mseed": _rows_mseed,
}


# -- format details ---------------------------------------------------------

def _sniff_delimiter(path: str) -> str:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        sample = f.read(8192)
    if not sample.strip():
        return ","
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",\t;| ")
        return dialect.delimiter
    except csv.Error:
        first = sample.splitlines()[0]
        counts = {d: first.count(d) for d in (",", "\t", ";", "|")}
        best = max(counts, key=counts.get)
        if counts[best] > 0:
            return best
        if " " in first.strip():
            return " "
        return ","


def _read_text_rows(path: str, delimiter: str, limit: int) -> list[list[str]]:
    rows = []
    with open(path, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter=delimiter)
        for raw in reader:
            if raw and any(cell.strip() for cell in raw):
                rows.append(raw)
            if len(rows) >= limit:
                break
    return rows


def _first_row_is_header(row: list[str]) -> bool:
    numeric = 0
    for cell in row:
        if _is_number(cell):
            numeric += 1
    return numeric < max(1, len(row) // 2)


def _guess_time_column(header: list[str], body: list[list[str]]) -> str:
    for name in header:
        if name.strip().lower() in _TIME_NAMES:
            return name.strip()
    if not body or len(header) < 2:
        return ""
    first = [_as_float(row[0]) for row in body if row]
    if first and all(v is not None for v in first) and _mostly_increasing(first):
        others_numeric = all(_is_number(row[1]) for row in body if len(row) > 1)
        if others_numeric and not _mostly_increasing(
                [_as_float(row[1]) for row in body if len(row) > 1 and _as_float(row[1]) is not None]):
            return header[0].strip()
    return ""


def _selected_columns(header, body, requested, time_column) -> list[str]:
    names = [h.strip() or f"c{i}" for i, h in enumerate(header)]
    if requested:
        wanted = requested if isinstance(requested, list) else str(requested).split(",")
        out = []
        for item in wanted:
            item = str(item).strip()
            if item.isdigit() and int(item) < len(names):
                out.append(names[int(item)])
            elif item in names:
                out.append(item)
            else:
                raise DatasetError(f"column {item!r} is not in the recording")
        return out
    numeric_idx = []
    width = max(len(r) for r in body) if body else len(names)
    for i in range(width):
        values = [row[i] for row in body if i < len(row) and row[i].strip()]
        if values and sum(_is_number(v) or v.strip().lower() == "nan" for v in values) >= max(1, len(values) // 2):
            numeric_idx.append(i)
    out = []
    for i in numeric_idx:
        name = names[i] if i < len(names) else f"c{i}"
        if time_column and name == time_column:
            continue
        out.append(name)
    return out


def _json_layout(doc, options: dict) -> tuple[list[str], str]:
    if isinstance(doc, dict):
        for key in ("data", "samples", "values", "records"):
            if isinstance(doc.get(key), list):
                doc = doc[key]
                break
        else:
            raise DatasetError("JSON recording must be an array of samples")
    if not isinstance(doc, list) or not doc:
        raise DatasetError("JSON recording must be a non-empty array")
    first = doc[0]
    if isinstance(first, (int, float)):
        return ["c0"], "one value per row"
    if isinstance(first, list):
        columns = [f"c{i}" for i in range(len(first))]
        return _apply_requested(columns, options.get("columns")), "array rows"
    if isinstance(first, dict):
        columns = [k for k, v in first.items()
                   if isinstance(v, (int, float)) and k.lower() not in _TIME_NAMES]
        if options.get("columns"):
            columns = _apply_requested(list(first), options.get("columns"))
        if not columns:
            raise DatasetError("JSON objects have no numeric field")
        return columns, "object rows"
    raise DatasetError("JSON rows must be numbers, arrays or objects")


def _json_rows(doc, columns: list[str]):
    if isinstance(doc, dict):
        for key in ("data", "samples", "values", "records"):
            if isinstance(doc.get(key), list):
                doc = doc[key]
                break
    for item in doc:
        if isinstance(item, (int, float)):
            yield [float(item)]
        elif isinstance(item, list):
            yield [float(item[int(name[1:])] if name.startswith("c") and name[1:].isdigit()
                         else item[i]) for i, name in enumerate(columns)]
        elif isinstance(item, dict):
            row = []
            ok = True
            for name in columns:
                value = item.get(name)
                if not isinstance(value, (int, float)) or isinstance(value, bool):
                    ok = False
                    break
                row.append(float(value))
            if ok:
                yield row


def _apply_requested(columns: list[str], requested) -> list[str]:
    if not requested:
        return columns
    wanted = requested if isinstance(requested, list) else str(requested).split(",")
    out = []
    for item in wanted:
        item = str(item).strip()
        if item.isdigit() and int(item) < len(columns):
            out.append(columns[int(item)])
        elif item in columns:
            out.append(item)
        else:
            raise DatasetError(f"column {item!r} is not in the recording")
    return out


def _npy_header(path: str) -> dict:
    with open(path, "rb") as f:
        magic = f.read(6)
        if magic != b"\x93NUMPY":
            raise DatasetError(f"{path} is not a NumPy array")
        major, _minor = struct.unpack("BB", f.read(2))
        if major == 1:
            header_len = struct.unpack("<H", f.read(2))[0]
        else:
            header_len = struct.unpack("<I", f.read(4))[0]
        header = ast.literal_eval(f.read(header_len).decode("latin1"))
        offset = f.tell()
    if header.get("fortran_order"):
        raise DatasetError("Fortran-ordered npy arrays are not read")
    return {"descr": header["descr"], "shape": tuple(header["shape"]), "offset": offset}


def _dtype_width(descr: str) -> int:
    return {"<f4": 4, "<f8": 8, "<i2": 2, "<i4": 4, "<i8": 8,
            "|i1": 1, "<u2": 2, ">f4": 4, ">f8": 8}.get(descr, 0) or _bad_dtype(descr)


def _bad_dtype(descr: str):
    raise DatasetError(f"npy dtype {descr} is not read")


def _unpacker(descr: str):
    fmt = {"<f4": "<f", "<f8": "<d", "<i2": "<h", "<i4": "<i", "<i8": "<q",
           "|i1": "b", "<u2": "<H", ">f4": ">f", ">f8": ">d"}[descr]
    size = struct.calcsize(fmt)

    def unpack(raw: bytes, offset: int):
        return struct.unpack_from(fmt, raw, offset)[0]
    unpack.size = size  # type: ignore[attr-defined]
    return unpack


def _parse_wfdb(hea: str) -> dict:
    with open(hea, "r", encoding="utf-8", errors="replace") as f:
        lines = [ln.strip() for ln in f if ln.strip() and not ln.startswith("#")]
    if not lines:
        raise DatasetError(f"{hea} is empty")
    head = lines[0].split()
    if len(head) < 2:
        raise DatasetError(f"{hea} is not a WFDB header")
    nsig = int(head[1])
    fs = float(head[2]) if len(head) > 2 else None
    nsamp = int(head[3]) if len(head) > 3 else None
    signals = []
    for line in lines[1:1 + nsig]:
        parts = line.split()
        if len(parts) < 2:
            raise DatasetError(f"bad WFDB signal line: {line}")
        signals.append({
            "file": parts[0],
            "fmt": int(parts[1].split("+")[0].split("x")[0]),
            "gain": (float(parts[2].split("/")[0].split("(")[0]) or 1.0) if len(parts) > 2 else 200.0,
            "name": parts[-1] if len(parts) > 8 else f"s{len(signals)}",
        })
    if len(signals) != nsig:
        raise DatasetError(f"{hea} declares {nsig} signals")
    fmt = signals[0]["fmt"]
    if any(sig["fmt"] != fmt for sig in signals):
        raise DatasetError("mixed WFDB sample formats are not read")
    dat = signals[0]["file"]
    if not os.path.isabs(dat):
        dat = os.path.join(os.path.dirname(hea), dat)
    return {"nsig": nsig, "fs": fs, "nsamp": nsamp, "fmt": fmt, "dat": dat,
            "gains": [sig["gain"] or 200.0 for sig in signals],
            "names": [sig["name"] for sig in signals]}


def _wfdb_samples(meta: dict):
    fmt = meta["fmt"]
    nsig = meta["nsig"]
    gains = meta["gains"]
    limit = meta["nsamp"]
    count = 0
    with open(meta["dat"], "rb") as f:
        if fmt == 212:
            while limit is None or count < limit:
                raw = f.read(3 * ((nsig + 1) // 2))
                if len(raw) < 3:
                    break
                values = _decode_212(raw, nsig)
                yield [values[i] / gains[i] for i in range(nsig)]
                count += 1
            return
        width = {16: 2, 61: 2, 80: 1, 160: 2, 24: 3, 32: 4, 8: 1}.get(fmt)
        if width is None:
            raise DatasetError(f"WFDB format {fmt} is not read")
        frame = width * nsig
        while limit is None or count < limit:
            raw = f.read(frame)
            if len(raw) < frame:
                break
            values = []
            for i in range(nsig):
                chunk = raw[i * width:(i + 1) * width]
                values.append(_decode_wfdb_int(fmt, chunk) / gains[i])
            yield values
            count += 1


def _decode_212(raw: bytes, nsig: int) -> list[int]:
    values = []
    i = 0
    while len(values) < nsig and i + 2 < len(raw):
        b0, b1, b2 = raw[i], raw[i + 1], raw[i + 2]
        first = b0 | ((b1 & 0x0F) << 8)
        second = b2 | ((b1 & 0xF0) << 4)
        values.append(_sign12(first))
        if len(values) < nsig:
            values.append(_sign12(second))
        i += 3
    return values


def _sign12(value: int) -> int:
    return value - 4096 if value >= 2048 else value


def _decode_wfdb_int(fmt: int, chunk: bytes) -> int:
    if fmt == 16:
        return struct.unpack("<h", chunk)[0]
    if fmt == 61:
        return struct.unpack(">h", chunk)[0]
    if fmt == 80:
        return chunk[0] - 128
    if fmt == 160:
        return struct.unpack("<H", chunk)[0] - 32768
    if fmt == 8:
        return struct.unpack("b", chunk)[0]
    if fmt == 32:
        return struct.unpack("<i", chunk)[0]
    if fmt == 24:
        value = chunk[0] | (chunk[1] << 8) | (chunk[2] << 16)
        return value - (1 << 24) if value >= (1 << 23) else value
    raise DatasetError(f"WFDB format {fmt} is not read")


def _parse_edf(path: str) -> dict:
    with open(path, "rb") as f:
        header = f.read(256)
        if len(header) < 256:
            raise DatasetError(f"{path} is shorter than an EDF header")
        header_bytes = int(header[184:192].decode("ascii").strip())
        n_records = int(header[236:244].decode("ascii").strip())
        duration = float(header[244:252].decode("ascii").strip())
        ns = int(header[252:256].decode("ascii").strip())
        rest = f.read(ns * 256)
    if len(rest) < ns * 256:
        raise DatasetError(f"{path} has a truncated EDF signal header")

    def field(block: bytes, start: int, width: int, index: int) -> str:
        base = start * ns + index * width
        # Signal headers are stored field by field, each field repeated ns times.
        return block[index * width:(index + 1) * width].decode("latin1").strip()

    # Rebuild by the EDF layout: labels, transducer, dimension, phys min/max,
    # dig min/max, prefilter, samples, reserved.
    labels, samples, phys_min, phys_max, dig_min, dig_max = [], [], [], [], [], []
    offset = 0
    widths = [16, 80, 8, 8, 8, 8, 8, 80, 8, 32]
    blocks = []
    for width in widths:
        blocks.append(rest[offset:offset + width * ns])
        offset += width * ns
    for i in range(ns):
        labels.append(blocks[0][i * 16:(i + 1) * 16].decode("latin1").strip() or f"s{i}")
        phys_min.append(float(blocks[3][i * 8:(i + 1) * 8].decode("ascii").strip()))
        phys_max.append(float(blocks[4][i * 8:(i + 1) * 8].decode("ascii").strip()))
        dig_min.append(float(blocks[5][i * 8:(i + 1) * 8].decode("ascii").strip()))
        dig_max.append(float(blocks[6][i * 8:(i + 1) * 8].decode("ascii").strip()))
        samples.append(int(blocks[8][i * 8:(i + 1) * 8].decode("ascii").strip()))
    rates = [s / duration if duration else None for s in samples]
    return {"header_bytes": header_bytes, "n_records": n_records, "duration": duration,
            "labels": labels, "samples": samples, "rates": rates,
            "phys_min": phys_min, "phys_max": phys_max,
            "dig_min": dig_min, "dig_max": dig_max}


def _edf_physical(meta: dict, sig: int, digital: int) -> float:
    dig_min, dig_max = meta["dig_min"][sig], meta["dig_max"][sig]
    phys_min, phys_max = meta["phys_min"][sig], meta["phys_max"][sig]
    if dig_max == dig_min:
        return float(digital)
    return (digital - dig_min) / (dig_max - dig_min) * (phys_max - phys_min) + phys_min


def _hdf5_layout(path: str, options: dict):
    import h5py
    found = []
    with h5py.File(path, "r") as f:
        def visit(name, obj):
            if isinstance(obj, h5py.Dataset) and obj.ndim in (1, 2) and obj.size:
                found.append(name)
        f.visititems(visit)
        requested = options.get("dataset") or options.get("columns")
        if requested:
            names = requested if isinstance(requested, list) else str(requested).split(",")
            names = [n.strip() for n in names if n.strip()]
        elif "strain/Strain" in found:
            names = ["strain/Strain"]
        else:
            names = found[:1]
        if not names:
            raise DatasetError(f"{path} has no numeric dataset")
        arrays = [f[name] for name in names]
        first = arrays[0]
        if first.ndim == 2 and len(names) == 1:
            channels = first.shape[1]
            rows = first.shape[0]
            columns = [names[0]]
        else:
            channels = len(names)
            rows = min(int(a.shape[0]) for a in arrays)
            columns = names
        rate = None
        for key in ("Xspacing", "sample_rate", "fs"):
            if key in first.attrs:
                spacing = float(first.attrs[key])
                rate = (1.0 / spacing) if key == "Xspacing" and spacing else spacing
                break
    notes = ["HDF5 dataset " + ", ".join(columns)]
    return channels, rows, rate, columns, notes


def _mat_layout(path: str, options: dict):
    arrays = _mat_arrays(path, None, options)
    names = list(arrays)
    channels = 0
    rows = None
    for arr in arrays.values():
        channels += 1 if arr.ndim == 1 else arr.shape[1]
        rows = arr.shape[0] if rows is None else min(rows, arr.shape[0])
    return channels, rows, names, ["MATLAB variables " + ", ".join(names)]


def _mat_arrays(path: str, columns, options: dict | None = None):
    import numpy as np
    from scipy.io import loadmat
    options = options or {}
    doc = loadmat(path)
    keys = [k for k in doc if not k.startswith("__")]
    requested = columns or options.get("keys") or options.get("columns")
    if requested:
        wanted = requested if isinstance(requested, list) else str(requested).split(",")
        keys = [k.strip() for k in wanted]
    else:
        timed = [k for k in keys if k.endswith("_time")]
        keys = timed or keys
    out = {}
    for key in keys:
        if key not in doc:
            raise DatasetError(f"MATLAB variable {key!r} is not in {path}")
        arr = np.asarray(doc[key])
        if arr.ndim == 2 and 1 in arr.shape:
            arr = arr.reshape(-1)
        out[key] = arr
    if not out:
        raise DatasetError(f"{path} has no numeric MATLAB variable")
    return out


def _mseed_layout(path: str):
    import obspy
    stream = obspy.read(path)
    if not stream:
        raise DatasetError(f"{path} has no miniSEED trace")
    columns = [tr.id for tr in stream]
    rows = min(tr.stats.npts for tr in stream)
    rate = float(stream[0].stats.sampling_rate)
    return len(stream), rows, rate, columns


def _column_indices(requested, channels: int, names: list[str] | None = None) -> list[int]:
    if not requested:
        return list(range(channels))
    wanted = requested if isinstance(requested, list) else str(requested).split(",")
    labels = list(names or [])
    out = []
    for item in wanted:
        item = str(item).strip()
        if item.isdigit():
            idx = int(item)
        elif item in labels:
            idx = labels.index(item)
        elif item.startswith("c") and item[1:].isdigit():
            idx = int(item[1:])
        else:
            raise DatasetError(f"column {item!r} is not in the recording")
        if idx < 0 or idx >= channels:
            raise DatasetError(f"column {idx} is outside 0..{channels - 1}")
        out.append(idx)
    return out


def _numeric_row(raw: list[str], indices: list[int]) -> list[float] | None:
    row = []
    for idx in indices:
        if idx >= len(raw):
            return None
        value = _as_float(raw[idx])
        if value is None:
            return None
        row.append(value)
    return row


def _is_number(text: str) -> bool:
    return _as_float(text) is not None


def _as_float(text: str):
    text = (text or "").strip()
    if not text or text.lower() == "nan":
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    if math.isnan(value) or math.isinf(value):
        return None
    return value


def _mostly_increasing(values: list[float]) -> bool:
    if len(values) < 3:
        return False
    rises = sum(1 for a, b in zip(values, values[1:]) if b > a)
    return rises >= len(values) - 2


def _as_bool(value, default: bool) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes")


def _optional_float(value):
    if value is None or value == "":
        return None
    return float(value)
