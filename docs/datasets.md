# Recordings

A run can fill each frame with one sample from a real recording. The probe still
writes the sequence number, the channel and the produce time, so loss and
staleness are measured the same way as on a synthetic payload.

```bash
svprobe inspect path/to/recording
svprobe run --sut loopback --dataset path/to/100.hea --rate 200 --duration 4
```

`inspect` recognises the format and prints the channels, the delimiter and the
sample rate when the file stores one. The web UI has the same recognition, and
every recognised field can be overridden before the run. Changing the recording
path clears the previous format and column overrides.

The repository ships two recordings used by the recording campaigns:

* `measurements/recordings/100.hea` with `100.dat` — MIT-BIH record 100, WFDB,
  channels `MLII` and `V5`, 360 Hz;
* `measurements/recordings/skab-valve1-1.csv` — SKAB valve 1, semicolon-delimited,
  with a `datetime` column that is not sent as a channel.

## Formats read with the standard library

| format | typical files | recognised from |
|---|---|---|
| delimited text | `.csv`, `.tsv`, `.dat`, `.txt` | suffix, then the delimiter |
| JSON / JSON Lines | `.json`, `.jsonl` | suffix or a leading `{` or `[` |
| NumPy | `.npy` | the `\x93NUMPY` magic |
| WFDB | `.hea` with `.dat` | the header record, formats 8, 16, 24, 32, 61, 80, 160, 212 |
| EDF | `.edf` | the EDF header |

A time column named `time`, `timestamp`, `datetime` or `t` is not sent as a
channel. Rows with a missing or non-numeric channel are skipped.

## Formats that need the datasets extra

```bash
pip install "streamviz-probe[datasets]"
```

| format | typical source | library |
|---|---|---|
| HDF5 | GWOSC strain files | h5py |
| MATLAB | CWRU bearing `.mat` files | scipy |
| miniSEED | IRIS seismometer traces | obspy |

Without that extra, `inspect` still names the format and says which library is
missing.

## Overrides

```bash
svprobe inspect recording.dat --dataset-format delimited --dataset-option delimiter=',' --dataset-option columns=1,2
svprobe run --sut kafka --address 10.0.0.5:19092 --dataset recording.csv --dataset-option columns=ax,ay
svprobe run --sut loopback --dataset measurements/recordings/100.hea --dataset-option columns=MLII,V5
```

A campaign file puts the same fields under `load`:

```json
{"load": {"dataset_path": "recordings/100.hea", "dataset_format": "auto"}}
```

The offered rate stays the rate in the run specification. The recording supplies
sample values. If the run is longer than the recording, the reader starts again
from the first sample.
