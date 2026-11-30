# polars_readstat
Polars plugin for SAS (`.sas7bdat`), Stata (`.dta`), and SPSS (`.sav`/`.zsav`) files.

The Python package wraps the Rust core in [polars_readstat_rs](https://crates.io/crates/polars-readstat-rs) and exposes a Polars-first API. The project includes cross-library parity tests and roundtrip checks to reduce regressions.

## Why use this?

- In project [benchmarks](#benchmark), polars_readstat is typically faster than pandas/pyreadstat (usually at least 4x faster), and can be much, much faster for loading subsets of rows or columns.
- It returns a Polars `LazyFrame`, so many polars operations that reduce the number of columns or rows you need can be pushed into the reader — only the data you actually need is read from disk.
- Lots of customization and options for reading metadata (quickly), handling formats and labels, special null encoding, etc. to flexibly handle many needs when converting stat software data into a polars dataframe
- Fast and low memory streaming of files to parquet, if you just want to get the data out of the original format to something more efficient ([see code below](#sink)).

## Install

```bash
uv add polars-readstat
```

or if you prefer pip:
```bash
pip install polars-readstat
```

## Docs/Core API
View the docs at [https://jrothbaum.github.io/polars_readstat/](https://jrothbaum.github.io/polars_readstat/) for more information than below on the options you can pass to the scan and write functions.

### 1) Lazy scan
```python
import polars as pl
from polars_readstat import scan_readstat

lf = scan_readstat("/path/file.sas7bdat")
#   do something
df = lf.collect()

df = (
    scan_readstat("/path/file.sas7bdat")
    .select(["SERIALNO", "AGEP"])   # column pushdown — only these columns are read
    .head(1_000)                    # row limit is pushed down too
    .filter(pl.col("AGEP") >= 18)   # filters applied to streamed batches to avoid loading full file into memory
    .collect()
)
```

### Cloud paths

```python
lf = scan_readstat("s3://my-bucket/path/file.sas7bdat")   # also gs:// and az://
```

Credentials come from the usual `AWS_*` / `GOOGLE_*` / `AZURE_*` environment variables, `~/.aws` files, or
`storage_options`, the same as for Polars. See [Cloud storage](docs/read.md#cloud-storage).

### 2) Getting metadata
```python
from polars_readstat import ScanReadstat

reader = ScanReadstat(path="/path/file.sav")
schema = reader.schema           # polars.Schema
metadata = reader.metadata       # dict with file info and per-column details
lf = reader.df                   # LazyFrame — same as calling scan_readstat(path)
```

`metadata` is a dict with a `variables` (SPSS/Stata) or `columns` (SAS) list. Each entry includes:
- `"name"` — column name
- `"label"` — variable label (description), if present
- `"value_labels"` — dict mapping coded values to label strings, if present

### Polars lazy evaluation

`scan_readstat` returns a `LazyFrame`, so Polars can push operations into the reader before any data is loaded:

**Read only specific columns** — column selection is pushed into the reader; unselected columns are never read from disk:
```python
lf = scan_readstat("file.sav")
df = lf.select(["id", "age", "income"]).collect()
```

**Read the first N rows** — `head()` / `limit()` stops the reader after N rows, so you never load the full file:
```python
df = scan_readstat("file.sas7bdat").head(1000).collect()
```

**Filter rows** — filters are applied in Polars after reading, but still benefit from column pushdown if combined with `.select()`:
```python
df = scan_readstat("file.dta").select(["id", "age"]).filter(pl.col("age") >= 18).collect()
```

The benchmark numbers below reflect these optimizations — the large "Subset: True" speedups come from column pushdown.

### 3) Write
Writing support is experimental and compatibility varies across tools. Stata roundtrip tests are included; SPSS roundtrip coverage is limited. Please report issues.

```python
from polars_readstat import write_readstat, write_sas_csv_import

write_readstat(df, "/path/out.dta")
write_readstat(df, "/path/out.sav")
write_sas_csv_import(df, "/path/out/sas_bundle", dataset_name="my_data")
```

`write_readstat` supports Stata (`dta`) and SPSS (`sav`).  
Use `write_sas_csv_import` for SAS-ingestible output (`.csv`, or `.csv.gz` with `gzip=True`, plus a `.sas` import script; see [docs/write.md](docs/write.md)). Binary `.sas7bdat` writing is not currently supported.

### 4) <a id="sink"></a>You just want to get the data into parquet (or any other polars-supported file type):

#### Fast, Low-RAM Conversion
```
scan_readstat("/path/file.sas7bdat").sink_parquet("/path/file.parquet")
```
To give context, I converted a very tall sas file (over 8 billion rows) that was 500GB on disk to parquet and never exceeded 1GB of RAM.

#### Keep the Row Order
Row order isn't guaranteed by default. Add `preserve_order=True` to keep the file's order; it shouldn't cost much (if any) extra RAM or speed.
```
scan_readstat("/path/file.sas7bdat",preserve_order=True).sink_parquet("/path/file.parquet")
```


## <a id="benchmark"></a>Benchmark 

Benchmarks compare four scenarios: 1) load the full file, 2) load a subset of columns (Subset:True), 3) filter to a subset of rows (Filter: True), 4) load a subset of columns and filter to a subset of rows (Subset:True, Filter: True).

Benchmark context:
- Machine: AMD Ryzen 7 8845HS (16 cores), 14 GiB RAM, Linux Mint 22
- Storage: external SSD
- Last run: November 30, 2026 — `polars-readstat` v0.27.1 vs pandas 3.0.5 (polars 1.44.1). The pyreadstat rows are from the May 14, 2026 run (v0.17.0), with speedups relative to that run's pandas times.
- Each file is already in the OS file cache (read once before timing)
- Method: wall-clock timings via Python `time.time()`

### Compared to Pandas and Pyreadstat (using read_file_multiprocessing for parallel processing in Pyreadstat)
#### SAS
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 0.50<br>(4.6×) | 0.08<br>(30.1×) | 0.80<br>(4.5×) | 0.06<br>(40.2×) |
| pandas | 2.32 | 2.41 | 3.61 | 2.41 |
| pyreadstat (May 14 run) | 6.76<br>(0.3×) | 1.64<br>(1.2×) | 7.86<br>(0.4×) | 2.18<br>(1.4×) |

#### Stata
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 0.20<br>(6.8×) | 0.11<br>(12.2×) | 0.25<br>(5.8×) | 0.12<br>(11.0×) |
| pandas | 1.35 | 1.34 | 1.44 | 1.32 |
| pyreadstat (May 14 run) | 5.48<br>(0.2×) | 4.57<br>(0.3×) | 5.67<br>(0.2×) | 7.69<br>(0.2×) |

#### SPSS
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 1.29<br>(66.0×) | 0.17<br>(3.8×) | 1.03<br>(83.2×) | 0.17<br>(3.8×) |
| pandas | 85.08 | 0.64 | 85.66 | 0.64 |
| pyreadstat (May 14 run) | 3.06<br>(22.3×) | 1.15<br>(0.5×) | 7.09<br>(9.7×) | 1.23<br>(0.5×) |

#### zsav
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 4.49<br>(5.3×) | 1.11<br>(2.2×) | 4.68<br>(5.2×) | 1.09<br>(2.3×) |
| pandas | 23.81 | 2.49 | 24.25 | 2.51 |

Detailed benchmark notes and dataset descriptions are in `BENCHMARKS.md`.


## Tests run

Test coverage includes:
- Cross-library comparisons on the pyreadstat and pandas test data, checking results against `polars-readstat==0.11.1`, [pyreadstat](https://github.com/Roche/pyreadstat), and [pandas](https://github.com/pandas-dev/pandas).
- Stata/SPSS read/write roundtrip tests.
- Large-file read/write benchmark runs on real-world data (results below).

If you want to run the same checks locally, helper scripts and tests are in `scripts/` and `tests/`.
