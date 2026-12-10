"""Eight additional recordings. Each one is a file from its publisher.

Importing this module registers the loaders. Checksums are the SHA-256 of the
bytes that were downloaded, not of a re-encoded copy.
"""

from __future__ import annotations

import struct
import zipfile
from pathlib import Path

import numpy as np

from src.datasets import (
    FRAME_SAMPLES,
    DatasetSpec,
    RealRecord,
    display_scale,
    register,
    spectral_reference,
)

_ROOT = Path(__file__).resolve().parents[1]


def _elements(buf: bytes):
    pos = 0
    limit = len(buf)
    while pos + 4 <= limit:
        word = struct.unpack_from("<I", buf, pos)[0]
        small_type = word & 0xFFFF
        small_size = word >> 16
        if 0 < small_size <= 4 and small_type in {1, 2, 3, 4, 5, 6, 7, 9, 12, 13, 16}:
            payload = buf[pos + 4 : pos + 4 + small_size]
            pos += 8
            yield small_type, payload
            continue
        if pos + 8 > limit:
            break
        nbytes = struct.unpack_from("<I", buf, pos + 4)[0]
        payload = buf[pos + 8 : pos + 8 + nbytes]
        pos += 8 + ((nbytes + 7) & ~7)
        yield word, payload


def read_mat_vectors(path: Path) -> dict[str, np.ndarray]:
    """Read uncompressed or zlib-compressed MATLAB 5 numeric vectors."""
    blob = Path(path).read_bytes()
    if b"7.3" in blob[:32]:
        raise ValueError(f"{path.name} is an HDF5 MATLAB file")
    pos = 128
    found: dict[str, np.ndarray] = {}
    while pos + 8 <= len(blob):
        dtype, nbytes = struct.unpack_from("<II", blob, pos)
        payload = blob[pos + 8 : pos + 8 + nbytes]
        pos += 8 + ((nbytes + 7) & ~7)
        if dtype == 15:
            import zlib
            payload = zlib.decompress(payload)
            dtype = 14
        if dtype != 14 or len(payload) < 16:
            continue
        parts = list(_elements(payload))
        if len(parts) < 4:
            continue
        dims = np.frombuffer(parts[1][1], dtype="<i4")
        name = parts[2][1].split(b"\x00", 1)[0].decode("ascii", "replace")
        raw = parts[3][1]
        if len(raw) % 8:
            continue
        values = np.frombuffer(raw, dtype="<f8")
        if values.size != int(np.prod(dims)) or values.size < 2:
            continue
        found[name] = np.array(values, dtype=np.float64, copy=True)
    if not found:
        raise ValueError(f"no numeric vectors in {path.name}")
    return found


def read_edf(path: Path):
    """Return labels, sample rates and physical-unit columns from a classic EDF."""
    with Path(path).open("rb") as handle:
        header = handle.read(256)
        n_records = int(header[236:244].decode("ascii"))
        duration = float(header[244:252].decode("ascii"))
        n_signals = int(header[252:256].decode("ascii"))
        table = handle.read(n_signals * 256)

        def field(start: int, width: int, index: int) -> str:
            at = start + index * width
            return table[at : at + width].decode("latin1").strip()

        # EDF stores one field for every signal, then the next field.
        label_at = 0
        transducer_at = n_signals * 16
        dimension_at = transducer_at + n_signals * 80
        pmin_at = dimension_at + n_signals * 8
        pmax_at = pmin_at + n_signals * 8
        dmin_at = pmax_at + n_signals * 8
        dmax_at = dmin_at + n_signals * 8
        samples_at = dmax_at + n_signals * 8 + n_signals * 80
        labels, per_record, pmin, pmax, dmin, dmax = [], [], [], [], [], []
        for index in range(n_signals):
            labels.append(field(label_at, 16, index))
            per_record.append(int(field(samples_at, 8, index) or "0"))
            pmin.append(float(field(pmin_at, 8, index) or "0"))
            pmax.append(float(field(pmax_at, 8, index) or "0"))
            dmin.append(float(field(dmin_at, 8, index) or "0"))
            dmax.append(float(field(dmax_at, 8, index) or "0"))
        columns = []
        rates = []
        kept_labels = []
        chosen = [
            i for i, label in enumerate(labels)
            if not label.lower().startswith("edf annotations") and per_record[i] > 0
        ]
        store = {i: np.empty(per_record[i] * n_records, dtype=np.float64) for i in chosen}
        for _record in range(n_records):
            for index in range(n_signals):
                raw = np.fromfile(handle, dtype="<i2", count=per_record[index])
                if index not in store:
                    continue
                if raw.size != per_record[index]:
                    raise ValueError(f"short record in {path.name}")
                span = dmax[index] - dmin[index]
                scale = 0.0 if span == 0 else (pmax[index] - pmin[index]) / span
                physical = (raw.astype(np.float64) - dmin[index]) * scale + pmin[index]
                start = _record * per_record[index]
                store[index][start : start + per_record[index]] = physical
        for index in chosen:
            kept_labels.append(labels[index])
            rates.append(per_record[index] / duration)
            columns.append(store[index])
    return kept_labels, rates, columns


def _same_rate(labels, rates, columns, minimum_hz: float):
    grouped: dict[int, list[int]] = {}
    for index, rate in enumerate(rates):
        if rate + 1e-6 < minimum_hz:
            continue
        grouped.setdefault(int(round(rate)), []).append(index)
    if not grouped:
        raise ValueError("no channel met the rate floor")
    rate = max(grouped)
    indexes = grouped[rate]
    length = min(len(columns[i]) for i in indexes)
    usable = (length // FRAME_SAMPLES) * FRAME_SAMPLES
    if usable < FRAME_SAMPLES:
        raise ValueError("recording shorter than one frame")
    physical = np.column_stack([columns[i][:usable] for i in indexes]).astype(np.float32)
    names = tuple(labels[i] for i in indexes)
    return rate, names, physical


def _scaled(key: str, spec: DatasetSpec, record: str, fs: int, names, physical: np.ndarray,
            units: str, preprocessing: str, checksums: dict, extra: dict | None = None) -> RealRecord:
    signals = display_scale(physical.astype(np.float64))
    meta = dict(spec.metadata)
    if extra:
        meta.update(extra)
    return RealRecord(
        dataset_key=key,
        dataset=meta,
        record=record,
        fs=int(fs),
        n_samples=int(signals.shape[0]),
        sig_names=tuple(names),
        signals_physical=physical.astype(np.float32),
        signals=signals,
        spectrum_reference=spectral_reference(signals),
        physical_units=units,
        preprocessing=preprocessing,
        checksums=checksums,
    )


def _load_cwru(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "cwru")
    spec = _spec("cwru")
    normal = read_mat_vectors(data_dir / "97.mat")
    fault = read_mat_vectors(data_dir / "105.mat")
    normal_name = next(name for name in normal if "DE" in name)
    fault_name = next(name for name in fault if "DE" in name)
    left = normal[normal_name]
    right = fault[fault_name]
    usable = (min(len(left), len(right)) // FRAME_SAMPLES) * FRAME_SAMPLES
    physical = np.column_stack((left[:usable], right[:usable]))
    return _scaled(
        "cwru", spec, "Normal_0+IR007_0", 12000,
        (f"97.mat {normal_name}", f"105.mat {fault_name}"),
        physical,
        "accelerometer voltage, drive-end",
        "per-file median removal and 99th-percentile amplitude scaling",
        checksums,
        {"fault_state": "steady labeled fault file, not an onset"},
    )


def _load_chbmit(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "chbmit")
    spec = _spec("chbmit")
    labels, rates, columns = read_edf(data_dir / "chb01_03.edf")
    rate, names, physical = _same_rate(labels, rates, columns, 200)
    summary = (data_dir / "chb01-summary.txt").read_text(encoding="ascii", errors="replace")
    start_s = end_s = None
    current = None
    for line in summary.splitlines():
        if line.startswith("File Name:"):
            current = line.split(":", 1)[1].strip()
        elif current == "chb01_03.edf" and line.startswith("Seizure Start Time:"):
            start_s = int(line.split(":", 1)[1].split()[0])
        elif current == "chb01_03.edf" and line.startswith("Seizure End Time:"):
            end_s = int(line.split(":", 1)[1].split()[0])
    if start_s is None or end_s is None:
        raise ValueError("chb01_03.edf has no seizure interval in the summary")
    onset = int(round(start_s * rate))
    return _scaled(
        "chbmit", spec, "chb01_03", rate, names, physical,
        "EEG, physical units from the EDF header",
        "per-channel median removal and 99th-percentile amplitude scaling",
        checksums,
        {
            "onset_file": "chb01_03.edf",
            "onset_start_s": start_s,
            "onset_end_s": end_s,
            "onset_sample": onset,
        },
    )


def _load_sleepedf(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "sleepedf")
    spec = _spec("sleepedf")
    labels, rates, columns = read_edf(data_dir / "SC4001E0-PSG.edf")
    rate, names, physical = _same_rate(labels, rates, columns, 50)
    return _scaled(
        "sleepedf", spec, "SC4001E0-PSG", rate, names, physical,
        "signal units from the EDF header",
        "per-channel median removal and 99th-percentile amplitude scaling; "
        "the night is replayed as a long recording, not scored into sleep stages",
        checksums,
    )


def _geocsv_column(path: Path):
    rate = None
    values = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("# sample_rate_hz:"):
            rate = float(line.split(":", 1)[1])
            continue
        if not line or line.startswith("#") or line.startswith("Time"):
            continue
        values.append(float(line.split(",")[1]))
    if rate is None or len(values) < FRAME_SAMPLES:
        raise ValueError(f"short GeoCSV {path.name}")
    return rate, np.asarray(values, dtype=np.float64)


def _load_iris(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "iris")
    spec = _spec("iris")
    rates = []
    columns = []
    names = []
    for name in ("IU.ANMO.00.BHZ.geocsv", "IU.ANMO.00.BH1.geocsv", "IU.ANMO.00.BH2.geocsv"):
        rate, column = _geocsv_column(data_dir / name)
        rates.append(rate)
        columns.append(column)
        names.append(name.split(".")[3])
    if any(abs(rate - rates[0]) > 1e-6 for rate in rates):
        raise ValueError("IRIS components do not share a sample rate")
    usable = (min(len(column) for column in columns) // FRAME_SAMPLES) * FRAME_SAMPLES
    physical = np.column_stack([column[:usable] for column in columns])
    return _scaled(
        "iris", spec, "IU.ANMO.00.2011-03-11T05:46:00Z", int(round(rates[0])),
        tuple(names), physical,
        "counts",
        "two-minute GeoCSV window, per-component median removal and "
        "99th-percentile amplitude scaling",
        checksums,
        {
            "station": "IU.ANMO.00",
            "channels": "BHZ,BH1,BH2",
            "start": "2011-03-11T05:46:00Z",
            "end": "2011-03-11T05:48:00Z",
        },
    )


def _load_pamap2(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "pamap2")
    spec = _spec("pamap2")
    import io
    outer_path = data_dir / "PAMAP2_Dataset.zip"
    with zipfile.ZipFile(outer_path) as outer:
        nested = [item for item in outer.namelist() if item.endswith("PAMAP2_Dataset.zip")]
        if nested:
            with outer.open(nested[0]) as source:
                blob = io.BytesIO(source.read())
            archive = zipfile.ZipFile(blob)
        else:
            archive = outer
        name = next(
            item for item in archive.namelist()
            if item.replace("\\", "/").endswith("Protocol/subject101.dat")
        )
        text = archive.read(name).decode("ascii", "replace")
        if nested:
            archive.close()
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        parts = line.split()
        # Timestamp, activity, heart rate, then the hand IMU. Columns 4-6 are
        # the hand 16 g accelerometer in the publisher's column layout.
        picked = []
        for index in (4, 5, 6):
            token = parts[index]
            picked.append(np.nan if token == "NaN" else float(token))
        rows.append(picked)
    physical_full = np.asarray(rows, dtype=np.float64)
    good = np.isfinite(physical_full).all(axis=1)
    physical_full = physical_full[good]
    usable = (len(physical_full) // FRAME_SAMPLES) * FRAME_SAMPLES
    physical = physical_full[:usable]
    return _scaled(
        "pamap2", spec, "Protocol/subject101", 100,
        ("hand_acc16_x", "hand_acc16_y", "hand_acc16_z"),
        physical,
        "m/s^2, hand IMU 16 g accelerometer",
        "rows with a missing sample removed; per-axis median removal and "
        "99th-percentile amplitude scaling. Native rate 100 Hz. Overload is "
        "the injected offered-load ratio",
        checksums,
        {"zip_member": name},
    )


def _load_skab(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "skab")
    spec = _spec("skab")
    lines = (data_dir / "valve1_0.csv").read_text(encoding="utf-8").splitlines()
    header = lines[0].split(";")
    names = header[1:-2]
    rows = []
    for line in lines[1:]:
        parts = line.split(";")
        rows.append([float(part) for part in parts[1:-2]])
    physical_full = np.asarray(rows, dtype=np.float64)
    usable = (len(physical_full) // FRAME_SAMPLES) * FRAME_SAMPLES
    if usable < FRAME_SAMPLES:
        raise ValueError("SKAB file is shorter than one frame")
    return _scaled(
        "skab", spec, "valve1/0", 1, tuple(names), physical_full[:usable],
        "valve-rig sensor units as published",
        "anomaly and changepoint columns are not replayed; per-channel "
        "median removal and 99th-percentile amplitude scaling",
        checksums,
    )


def _load_metropt(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "metropt")
    spec = _spec("metropt")
    rows = []
    names = None
    with zipfile.ZipFile(data_dir / "metropt3.zip") as archive:
        with archive.open("MetroPT3(AirCompressor).csv") as handle:
            header = handle.readline().decode("utf-8").strip().split(",")
            names = header[2:]
            for _ in range(20000):
                raw = handle.readline()
                if not raw:
                    break
                parts = raw.decode("utf-8").strip().split(",")
                rows.append([float(part) for part in parts[2:]])
    physical_full = np.asarray(rows, dtype=np.float64)
    usable = (len(physical_full) // FRAME_SAMPLES) * FRAME_SAMPLES
    return _scaled(
        "metropt", spec, "MetroPT3 excerpt 20000", 1,
        tuple(names), physical_full[:usable],
        "mixed analogue and digital compressor channels",
        "first 20000 data rows of MetroPT3(AirCompressor).csv; the published "
        "timestamp step is 10 s. Per-channel median removal and "
        "99th-percentile amplitude scaling",
        checksums,
        {"excerpt_rows": 20000, "log_step_s": 10},
    )


def _load_ims(data_dir: Path) -> RealRecord:
    from src.datasets import verify_files
    checksums = verify_files(data_dir, "ims")
    spec = _spec("ims")
    target = data_dir / "ims_snapshot.txt"
    if not target.is_file():
        raise FileNotFoundError(target)
    rows = []
    for line in target.read_text(encoding="ascii", errors="replace").splitlines():
        if not line.strip():
            continue
        rows.append([float(part) for part in line.replace(",", " ").split()])
    physical_full = np.asarray(rows, dtype=np.float64)
    if physical_full.ndim != 2 or physical_full.shape[0] < FRAME_SAMPLES:
        raise ValueError("IMS snapshot is shorter than one frame")
    usable = (physical_full.shape[0] // FRAME_SAMPLES) * FRAME_SAMPLES
    names = tuple(f"ch{i+1}" for i in range(physical_full.shape[1]))
    return _scaled(
        "ims", spec, target.stem, 20000, names, physical_full[:usable],
        "accelerometer counts",
        "one run-to-failure snapshot; per-channel median removal and "
        "99th-percentile amplitude scaling",
        checksums,
    )


_SPECS: dict[str, DatasetSpec] = {}


def _spec(key: str) -> DatasetSpec:
    return _SPECS[key]


def _register(spec: DatasetSpec) -> None:
    _SPECS[spec.key] = spec
    register(spec)


_register(DatasetSpec(
    key="cwru",
    label="CWRU bearing — normal and one fault file",
    domain="Rotating machinery / vibration",
    name="Case Western Reserve University Bearing Data Center, 97.mat and 105.mat",
    version="12 kHz drive end",
    publisher="Case Western Reserve University Bearing Data Center",
    license="Files downloaded from the Bearing Data Center. The same bytes are in the CC BY 4.0 deposit 10.5281/zenodo.10986655.",
    doi="10.5281/zenodo.10986655",
    url="https://engineering.case.edu/bearingdatacenter/download-data-file",
    citation=(
        "Case Western Reserve University Bearing Data Center. 97.mat is the "
        "normal-baseline file Normal_0 and 105.mat is the 12 kHz drive-end "
        "inner-race file IR007_0 (0.007 inch), as labeled on the center's "
        "download tables. van den Hoogen, J. (2024). Case Western Reserve "
        "University Bearing Dataset Pt.1 [Dataset]. Zenodo. "
        "https://doi.org/10.5281/zenodo.10986655. The local SHA-256 matches "
        "that deposit's MD5 for both files."
    ),
    acknowledgement="These two files are a steady normal state and a steady fault state.",
    physical_units="accelerometer voltage, drive-end",
    preprocessing="per-file robust display scaling",
    download_base="https://engineering.case.edu/sites/default/files/",
    files={
        "97.mat": "16bf48babcf1c7ac224bc1a81cd9eafdb27e42d5cf559761907e067e8eeadf3c",
        "105.mat": "f80b0ea04fd06b372a0eaec7c056543ea37e4bb4727a5b173d2a5bacd2aa9cab",
    },
    required_files=("97.mat", "105.mat"),
    data_dir=_ROOT / "data" / "cwru",
    loader=_load_cwru,
))

_register(DatasetSpec(
    key="chbmit",
    label="CHB-MIT scalp EEG — one annotated seizure hour",
    domain="Biomedical / EEG",
    name="CHB-MIT Scalp EEG Database, chb01_03",
    version="1.0.0",
    publisher="PhysioNet",
    license="Open Data Commons Attribution License v1.0 (ODC-By 1.0)",
    doi="10.13026/C2K01R",
    url="https://physionet.org/content/chbmit/1.0.0/",
    citation=(
        "Guttag, J. (2010). CHB-MIT Scalp EEG Database (version 1.0.0). "
        "PhysioNet. https://doi.org/10.13026/C2K01R."
    ),
    acknowledgement="Seizure times are read from chb01-summary.txt.",
    physical_units="EEG, physical units from the EDF header",
    preprocessing="per-channel robust display scaling",
    download_base="https://physionet.org/files/chbmit/1.0.0/",
    files={
        "chb01_03.edf": "4c4a95a9b4331aeaadadd538763eb2e735950d9aa615b85ee6246c784be8ae90",
        "chb01-summary.txt": "77e86183845192d147c88a9bb4263c2b4a32e936c6236029770f86ca2ea023db",
    },
    required_files=("chb01_03.edf", "chb01-summary.txt"),
    data_dir=_ROOT / "data" / "chbmit",
    loader=_load_chbmit,
    file_urls={
        "chb01_03.edf": "https://physionet.org/files/chbmit/1.0.0/chb01/chb01_03.edf",
        "chb01-summary.txt": "https://physionet.org/files/chbmit/1.0.0/chb01/chb01-summary.txt",
    },
))

_register(DatasetSpec(
    key="sleepedf",
    label="Sleep-EDF — one cassette night",
    domain="Biomedical / polysomnography",
    name="Sleep-EDF Expanded, SC4001E0-PSG",
    version="1.0.0",
    publisher="PhysioNet",
    license="Open Data Commons Attribution License v1.0 (ODC-By 1.0)",
    doi="10.13026/C2X676",
    url="https://physionet.org/content/sleep-edfx/1.0.0/",
    citation=(
        "Kemp, B., Zwinderman, A., Tuk, B., Kamphuisen, H., & Oberyé, J. (2000). "
        "Analysis of a sleep-dependent neuronal feedback loop: the slow-wave "
        "microcontinuity of the EEG. IEEE Transactions on Biomedical Engineering, "
        "47(9), 1185–1194. https://doi.org/10.1109/10.867928. "
        "Goldberger, A. L., et al. (2000). PhysioBank, PhysioToolkit, and "
        "PhysioNet. Circulation, 101(23), e215–e220. Dataset DOI 10.13026/C2X676."
    ),
    acknowledgement="The night is used as a long recording, not for sleep-stage scoring.",
    physical_units="signal units from the EDF header",
    preprocessing="per-channel robust display scaling",
    download_base="https://physionet.org/files/sleep-edfx/1.0.0/",
    files={
        "SC4001E0-PSG.edf": "2b40a18adf76af69a42d6db1f30f31d26b369f6d27ca0050ef30147ef892b131",
    },
    required_files=("SC4001E0-PSG.edf",),
    data_dir=_ROOT / "data" / "sleepedf",
    loader=_load_sleepedf,
    file_urls={
        "SC4001E0-PSG.edf": (
            "https://physionet.org/files/sleep-edfx/1.0.0/sleep-cassette/SC4001E0-PSG.edf"
        ),
    },
))

_register(DatasetSpec(
    key="iris",
    label="IRIS IU.ANMO three-component window",
    domain="Seismology",
    name="IU ANMO location 00, BHZ/BH1/BH2, 2011-03-11T05:46:00Z to 05:48:00Z",
    version="GeoCSV 2.0",
    publisher="EarthScope / IRIS",
    license="The IU network is cited by its FDSN network DOI.",
    doi="10.7914/SN/IU",
    url="https://www.fdsn.org/networks/detail/IU/",
    citation=(
        "Albuquerque Seismological Laboratory/USGS. (2014). "
        "Global Seismograph Network (GSN - IRIS/USGS) [Dataset]. "
        "International Federation of Digital Seismograph Networks. "
        "https://doi.org/10.7914/SN/IU."
    ),
    acknowledgement=(
        "Window IU.ANMO.00 BHZ, BH1 and BH2 from 2011-03-11T05:46:00Z "
        "to 2011-03-11T05:48:00Z. BH1 and BH2 are the horizontal components "
        "operating at that time."
    ),
    physical_units="counts",
    preprocessing="per-component robust display scaling",
    download_base="https://service.earthscope.org/fdsnws/dataselect/1/query",
    files={
        "IU.ANMO.00.BHZ.geocsv": "83e397689fe6f0b83b30579fe52dc5379e3e5488ffbcec2fcdf9a777fdeae370",
        "IU.ANMO.00.BH1.geocsv": "5fd9693c69da5e22e2c035789e5c669e9d11a0d2a18d19461e47cc8c63dc42d5",
        "IU.ANMO.00.BH2.geocsv": "15814fdffeb157c5b9e268a988b6985836d100bf04746a37f829218cf2952680",
    },
    required_files=(
        "IU.ANMO.00.BHZ.geocsv",
        "IU.ANMO.00.BH1.geocsv",
        "IU.ANMO.00.BH2.geocsv",
    ),
    data_dir=_ROOT / "data" / "iris",
    loader=_load_iris,
    file_urls={
        "IU.ANMO.00.BHZ.geocsv": (
            "https://service.earthscope.org/fdsnws/dataselect/1/query?net=IU&sta=ANMO"
            "&loc=00&cha=BHZ&starttime=2011-03-11T05:46:00&endtime=2011-03-11T05:48:00"
            "&format=geocsv.tspair"
        ),
        "IU.ANMO.00.BH1.geocsv": (
            "https://service.earthscope.org/fdsnws/dataselect/1/query?net=IU&sta=ANMO"
            "&loc=00&cha=BH1&starttime=2011-03-11T05:46:00&endtime=2011-03-11T05:48:00"
            "&format=geocsv.tspair"
        ),
        "IU.ANMO.00.BH2.geocsv": (
            "https://service.earthscope.org/fdsnws/dataselect/1/query?net=IU&sta=ANMO"
            "&loc=00&cha=BH2&starttime=2011-03-11T05:46:00&endtime=2011-03-11T05:48:00"
            "&format=geocsv.tspair"
        ),
    },
))

_register(DatasetSpec(
    key="pamap2",
    label="PAMAP2 — protocol subject 101",
    domain="Wearable activity / inertial",
    name="PAMAP2 Physical Activity Monitoring, Protocol/subject101.dat",
    version="UCI 231",
    publisher="UCI Machine Learning Repository",
    license="Creative Commons Attribution 4.0 International (CC BY 4.0)",
    doi="10.24432/C5NW2H",
    url="https://archive.ics.uci.edu/dataset/231/pamap2+physical+activity+monitoring",
    citation=(
        "Reiss, A. (2012). PAMAP2 Physical Activity Monitoring [Dataset]. "
        "UCI Machine Learning Repository. https://doi.org/10.24432/C5NW2H."
    ),
    acknowledgement="One protocol subject. The hand 16 g accelerometer is replayed.",
    physical_units="m/s^2",
    preprocessing="missing rows removed; per-axis robust display scaling",
    download_base="https://archive.ics.uci.edu/static/public/231/",
    files={
        "PAMAP2_Dataset.zip": "76b3580bd5a804121f507717cb498c66a312ef5c774f4a78ac470e6558add352",
    },
    required_files=("PAMAP2_Dataset.zip",),
    data_dir=_ROOT / "data" / "pamap2",
    loader=_load_pamap2,
    file_urls={
        "PAMAP2_Dataset.zip": (
            "https://archive.ics.uci.edu/static/public/231/pamap2+physical+activity+monitoring.zip"
        ),
    },
))

_register(DatasetSpec(
    key="skab",
    label="SKAB — one valve recording",
    domain="Industrial process / anomaly",
    name="SKAB valve1/0.csv",
    version="0.9",
    publisher="waico",
    license="GNU General Public License v3.0",
    doi="10.34740/kaggle/dsv/1693952",
    url="https://github.com/waico/SKAB",
    citation=(
        "Katser, I. D., & Kozitsin, V. O. (2020). Skoltech Anomaly Benchmark (SKAB) "
        "[Dataset]. Kaggle. https://doi.org/10.34740/kaggle/dsv/1693952."
    ),
    acknowledgement="valve1/0.csv from the SKAB repository.",
    physical_units="valve-rig sensor units as published",
    preprocessing="label columns excluded; per-channel robust display scaling",
    download_base="https://raw.githubusercontent.com/waico/SKAB/master/data/",
    files={
        "valve1_0.csv": "16af3f71313a23dd33d9b7b8065d836d05c3f9257588881cc7fbe07c076d9dc8",
    },
    required_files=("valve1_0.csv",),
    data_dir=_ROOT / "data" / "skab",
    loader=_load_skab,
    file_urls={
        "valve1_0.csv": "https://raw.githubusercontent.com/waico/SKAB/master/data/valve1/0.csv",
    },
))

_register(DatasetSpec(
    key="metropt",
    label="MetroPT-3 — first 20000 logged rows",
    domain="Railway compressor / maintenance",
    name="MetroPT-3 air-production excerpt",
    version="UCI 791",
    publisher="UCI Machine Learning Repository",
    license="Creative Commons Attribution 4.0 International (CC BY 4.0)",
    doi="10.24432/C5VW3R",
    url="https://archive.ics.uci.edu/dataset/791/metropt+3+dataset",
    citation=(
        "Davari, N., Veloso, B., Ribeiro, R., & Gama, J. (2021). MetroPT-3 Dataset "
        "[Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5VW3R."
    ),
    acknowledgement=(
        "The checksum is the official zip. The loader reads the first 20000 "
        "data rows of MetroPT3(AirCompressor).csv."
    ),
    physical_units="mixed analogue and digital compressor channels",
    preprocessing="excerpt of the official CSV; per-channel robust display scaling",
    download_base="https://archive.ics.uci.edu/static/public/791/",
    files={
        "metropt3.zip": "aab991a970e58210de853bb8078ce0e63abb4d9412fdc5c79792dae3d8e1721a",
    },
    required_files=("metropt3.zip",),
    data_dir=_ROOT / "data" / "metropt",
    loader=_load_metropt,
    file_urls={
        "metropt3.zip": "https://archive.ics.uci.edu/static/public/791/metropt%2B3%2Bdataset.zip",
    },
))

_register(DatasetSpec(
    key="ims",
    label="NASA IMS bearing — one snapshot",
    domain="Rotating machinery / run-to-failure",
    name="IMS bearing run-to-failure snapshot",
    version="NASA PCoE",
    publisher="NASA Prognostics Center of Excellence",
    license="United States government work (https://www.usa.gov/government-works)",
    doi="10.1016/j.jsv.2005.03.007",
    url="https://data.nasa.gov/dataset/ims-bearings",
    citation=(
        "Lee, J., Qiu, H., Yu, G., Lin, J., and Rexnord Technical Services (2007). "
        "IMS bearing data set. NASA Prognostics Data Repository, NASA Ames Research "
        "Center. The catalog page does not list a dataset DOI. Qiu, H., Lee, J., "
        "Lin, J., and Yu, G. (2006). Wavelet filter-based weak signature detection "
        "method and its application on rolling element bearing prognostics. Journal "
        "of Sound and Vibration, 289(4-5), 1066-1090. "
        "https://doi.org/10.1016/j.jsv.2005.03.007."
    ),
    acknowledgement=(
        "Snapshot 1st_test/2003.10.22.12.06.24 extracted from IMS/1st_test.rar in "
        "the NASA zip. The zip SHA-256 is "
        "6cb42c263b0281c725abf99f4b9fcf49915c949f31dbd2333877dc2e06ce9ec2. "
        "data.nasa.gov did not connect from the workstation; the zip was fetched "
        "on the receiver."
    ),
    physical_units="accelerometer counts",
    preprocessing="per-channel robust display scaling",
    download_base="https://data.nasa.gov/docs/legacy/",
    files={
        "ims_snapshot.txt": "33e98b8e7c0c324b8264b4a6425df451be1ee98b45517353a39b76634034c86d",
    },
    required_files=("ims_snapshot.txt",),
    data_dir=_ROOT / "data" / "ims",
    loader=_load_ims,
))
