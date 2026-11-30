# Read

## `scan_readstat(path, **kwargs)`

Returns a Polars `LazyFrame` for SAS (`.sas7bdat`, `.xpt`/`.xpt5`/`.xpt8`), Stata (`.dta`), and SPSS (`.sav`/`.zsav`/`.por`) files.

```python
from polars_readstat import scan_readstat

lf = scan_readstat("file.sas7bdat")
df = lf.collect()
```

Because `scan_readstat` returns a `LazyFrame`, Polars can push operations into the reader before data is loaded:

- **Column selection** — only the selected columns are decoded and kept (for cloud paths the whole file is still downloaded; see [Cloud storage](#cloud-storage)):
  ```python
  df = scan_readstat("file.sav").select(["id", "age"]).collect()
  ```
- **Row limit** — `head()` / `limit()` stops the reader after N rows without loading the full file:
  ```python
  df = scan_readstat("file.sas7bdat").head(1000).collect()
  ```
- **Filtering** — row filters are applied in Polars after reading, but still benefit from column pushdown:
  ```python
  df = scan_readstat("file.dta").select(["id", "age"]).filter(pl.col("age") >= 18).collect()
  ```

Key parameters:

| Parameter | Default | Notes |
| --- | --- | --- |
| `preserve_order` | `False` | Preserve row order or expose a row index (see below). |
| `missing_string_as_null` | `False` | Convert empty strings to `null`. |
| `value_labels_as_strings` | `False` | For labeled numeric columns, return label strings. |
| `schema_overrides` | `None` | Dict of `{column: polars_dtype}`. |
| `batch_size` | `None` | Rows per internal chunk during collect. Auto-inferred if `None`. |
| `informative_nulls` | `None` | Capture user-defined missing indicators. |
| `threads` | `None` | Number of threads. Defaults to the Polars thread pool size. |
| `compress` | `None` | Optional type compression after scan. |
| `catalog` | `None` | SAS catalog for value labels. See [SAS catalog](#sas-catalog). |
| `storage_options` | `None` | Credentials and settings for a cloud `path` (`s3://`, `gs://`, `az://`). See [Cloud storage](#cloud-storage). |
| `bad_rows` | `"error"` | SAS only. A compressed row a damaged file keeps from being decoded fails the read (`"error"`) or is read as missing values with a warning (`"null"`), keeping the row count and order. See [Damaged SAS files](#damaged-sas-files). |

## Damaged SAS files

In a compressed `.sas7bdat`, each row is located through a pointer that records its compressed
length. When that length is corrupt but the row's data is intact, the row is read the way SAS
reads it (decoded until the row is full) and a warning is printed. SAS reads such files too, with
`ERROR: An internal error has occurred while reading a compressed file`.

A row whose data cannot be decoded fails the read by default, naming the page. Pass
`bad_rows="null"` to read such rows as missing values instead: numbers are `null`, strings are
blank (or `null` with `missing_string_as_null=True`), and a warning is printed to stderr for each
one (the first 20 in a session; later ones are not printed).

```python
df = read_readstat("damaged.sas7bdat", bad_rows="null")
```

## Cloud storage

`path` can be a cloud URL: `s3://`, `gs://` or `az://`. S3-compatible servers can be used by setting
`aws_endpoint_url` in `storage_options`. It works the same way for every format and for `scan_readstat`,
`ScanReadstat`, `read_readstat`, `read_sas7bcat`, and the `catalog=` argument.

```python
from polars_readstat import scan_readstat

lf = scan_readstat("s3://my-bucket/path/file.sas7bdat")
df = lf.select(["id", "age"]).collect()

# S3-compatible server (plain HTTP shown for a local test server)
lf = scan_readstat("s3://bucket/file.dta", storage_options={
    "aws_endpoint_url": "http://127.0.0.1:9000",
    "aws_allow_http": "true",
    "aws_access_key_id": "...",
    "aws_secret_access_key": "...",
})

# A catalog can be a cloud URL too
lf = scan_readstat("s3://bucket/file.sas7bdat", catalog="s3://bucket/formats.sas7bcat")
```

**Credentials and region** are resolved the way Polars resolves them for `scan_parquet`, so the same
setup works for both. For `s3://`, from lowest to highest precedence:

1. the `AWS_*` environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
   `AWS_SESSION_TOKEN`, `AWS_REGION`, ...);
2. the region in `~/.aws/config` and the keys in `~/.aws/credentials`: the first value found in each
   file (commented-out lines are ignored). `AWS_PROFILE` is **not** consulted, so with several profiles
   export the one you want as `AWS_*` variables;
3. `storage_options`, which override everything above. The keys are the ones Polars documents
   (`aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `aws_region`,
   `aws_endpoint_url`, `aws_allow_http`, ...).

If no region is set (and no custom endpoint), the bucket's region is looked up once. For `gs://` and
`az://`, the usual `GOOGLE_*` / `AZURE_*` environment variables are read first, then `storage_options`.
SSO, `aws login` and assume-role profiles are not read; export their credentials as environment
variables instead, e.g. `eval "$(aws configure export-credentials --format env)"`.

**What is downloaded.** The readers fetch the file in large ranges, and every byte is fetched about once
(roughly 1.0 to 1.1 times the file size). These formats store whole rows together, so
`select(...)` / `filter(...)` do **not** reduce the download; they only reduce what is kept in memory.
`head(n)` / `limit(n)` do: only the first range or two (about 10 to 20 MB) is fetched. In our tests
download speed was limited by the network link, not the reader.

## Compression options

`compress` accepts:

- `True`: enable all read-side compression transforms
- `False` / `None`: disable read-side compression
- a `CompressOptions` object
- a plain dict with the same fields

This is read-side type compression — distinct from the Stata writer's `compress` flag (dtype narrowing on write) and the SPSS writer's `compressed` flag (SAV file-level bytecode compression); see [Write](write.md).

Fields:

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `False` | Enable compression after scan. |
| `cols` | `None` | Restrict compression to a list of column names. |
| `compress_numeric` | `False` | Downcast numeric types where safe. |
| `datetime_to_date` | `False` | Convert datetime columns to date when possible. |
| `string_to_numeric` | `False` | Convert strings to numeric when safe. |
| `infer_compress_length` | `None` | Limit compression inference to the first N rows. |

### Informative Nulls

SAS, Stata, and SPSS files support user-defined missing value codes (SAS `.A`–`.Z`, Stata `.a`–`.z`, SPSS discrete/range missings). By default these are read as `null`.

Use `informative_nulls` to capture the missing-value indicator alongside the data value.

```python
from polars_readstat import scan_readstat, InformativeNullOpts

lf = scan_readstat(
    "file.dta",
    informative_nulls=InformativeNullOpts(columns="all"),
)
```

`informative_nulls` accepts either an `InformativeNullOpts` dataclass or a plain dict.
The default indicator suffix is `_null` (used in `separate_column` mode).

### Modes

| Mode | Description |
| --- | --- |
| `"separate_column"` (default) | Adds a parallel `String` column `<col><suffix>` after each tracked column. |
| `"struct"` | Wraps each `(value, indicator)` pair into a `Struct` column. |
| `"merged_string"` | Merges into a single `String` column (value as string, or the indicator code). |

```python
from polars_readstat import InformativeNullOpts

opts = InformativeNullOpts(
    columns=["income", "age"],
    mode="separate_column",
    suffix="_missing",
    use_value_labels=True,
)
```

## Preserve order options

`preserve_order` accepts:

| Value | Behavior |
| --- | --- |
| `False` | Batches may arrive out of order (default). |
| `True` | Batches arrive in file order. |
| `PreserveOrderOpts(...)` or `dict` | Add a row index column (see modes below). |

`PreserveOrderOpts` fields:

| Field | Default | Description |
| --- | --- | --- |
| `mode` | `"buffered"` | `"buffered"`, `"row_index"`, or `"sort"`. |
| `row_index_name` | `"row_index"` | Column name when mode is `"row_index"` or `"sort"`. |

Modes:

| Mode | Description |
| --- | --- |
| `"buffered"` | Batches arrive in file order (same as `True`). |
| `"row_index"` | Add a row index column; batches may arrive out of order, so sort on it later if needed. |
| `"sort"` | Add a row index, sort by it, then drop it. |

Example:

```python
from polars_readstat import scan_readstat, PreserveOrderOpts

lf = scan_readstat(
    "file.sas7bdat",
    preserve_order=PreserveOrderOpts(mode="row_index", row_index_name="__row_idx"),
)
```

## SAS Transport (XPT)

`.xpt`, `.xpt5`, and `.xpt8` files (SAS Transport v5/v8) are supported via the same `scan_readstat` / `ScanReadstat` API. Reading is parallelised by row range.

```python
lf = scan_readstat("file.xpt")
df = lf.collect()
```

SAS Transport files do not carry value labels. Use the `catalog` parameter with a `.sas7bcat` file to attach labels from a separate catalog (see [SAS catalog](#sas-catalog)).

## SPSS Portable (POR)

`.por` files are supported via the same `scan_readstat` / `ScanReadstat` API. Variable names are always uppercase in POR files. The format is read in a single sequential pass; streaming and threading options have no effect.

## SAS catalog

SAS stores value labels in a separate format catalog (`.sas7bcat`). The `catalog` parameter lets you attach those labels when reading.

`catalog` accepts:

- a path to a `.sas7bcat` file
- a pre-built `{format_name: {code: label}}` dict

When `catalog` is set and `value_labels_as_strings=True`, columns whose SAS format name appears in the catalog are returned as strings with codes replaced by their labels.

```python
from polars_readstat import scan_readstat

lf = scan_readstat(
    "file.sas7bdat",
    catalog="formats.sas7bcat",
    value_labels_as_strings=True,
)
df = lf.collect()
```

To inspect which labels would be applied without collecting data, use `ScanReadstat.catalog_labels`:

```python
from polars_readstat import ScanReadstat

reader = ScanReadstat("file.sas7bdat", catalog="formats.sas7bcat")
print(reader.catalog_labels)
# {"sex": {1.0: "Male", 2.0: "Female"}, ...}
```

`catalog_labels` is a column-name-keyed dict (mapped from format names via the file metadata), or `None` if no catalog was provided.

## `ScanReadstat(path, **kwargs)`

Reader object that exposes `schema`, `metadata`, `catalog_labels`, and `df`. Useful when you need file metadata before collecting data. Accepts the same parameters as `scan_readstat`.

```python
from polars_readstat import ScanReadstat

reader = ScanReadstat("file.dta")

print(reader.schema)
print(reader.metadata["row_count"])

df = reader.df.collect()

# With a SAS catalog
reader = ScanReadstat("file.sas7bdat", catalog="formats.sas7bcat")
print(reader.catalog_labels)   # column-name-keyed label dicts
df = reader.df.collect()       # re-uses already-read metadata
```

Metadata structure varies by format.

### SAS (`.sas7bdat`)

Per-variable info is under the `columns` key.

```python
{
  "row_count": 10,
  "column_count": 100,
  "table_name": "TEST1",
  "file_encoding": "WINDOWS-1252",
  "sas_release": "9.0401M1",
  "compression": "None",
  "creator_proc": "DATASTEP",
  "columns": [
    {
      "name": "Column1",
      "label": null,
      "format": "BEST",
      "type": "Numeric",
      "length": 8,
      "offset": 0
    },
    {
      "name": "Column4",
      "label": null,
      "format": "MMDDYY",
      "type": "Numeric",
      "length": 8,
      "offset": 16
    },
    ...
  ]
}
```

SAS `.sas7bdat` files do not contain value labels.

### Stata (`.dta`)

Per-variable info is under the `variables` key.

```python
{
  "row_count": 30,
  "version": 118,
  "byte_order": "Little",
  "encoding": "UTF-8",
  "data_label": null,
  "timestamp": " 8 Aug 2016 15:21",
  "variables": [
    {
      "name": "ethnicsn",
      "label": "ethnicity, senegal",
      "format": "%8.0g",
      "type": "Numeric(Int)",
      "value_label_name": "ETHNICSN",
      "value_labels": {
        "101": "bainouk",
        "102": "badiaranke",
        ...
      }
    },
    ...
  ]
}
```

### SPSS (`.sav` / `.zsav`)

Per-variable info is under the `variables` key. SPSS exposes the richest variable-level metadata.

```python
{
  "row_count": 5,
  "version": 2,
  "compression": "RLE",
  "encoding": "windows-1252",
  "file_label": null,
  "variables": [
    {
      "name": "mylabl",
      "label": "labeled",
      "type": "Numeric",
      "measure": "Scale",
      "alignment": "Right",
      "display_width": 8,
      "decimal_places": 2,
      "format_type": 5,
      "format_width": 8,
      "format_decimals": 2,
      "format_class": null,
      "value_label": "labels0",
      "value_labels": {
        "1": "Male",
        "2": "Female"
      },
      "missing_doubles": [],
      "missing_strings": [],
      "missing_range": false,
      ...
    },
    ...
  ]
}
```

#### SPSS format fields

Each variable includes three format fields from the SAV file header:

- `format_type` — integer code identifying the SPSS format (see table below)
- `format_width` — total display width in characters
- `format_decimals` — number of decimal places

You can reconstruct the SPSS format string as `{name}{width}.{decimals}`, e.g. `format_type=5, format_width=8, format_decimals=2` → `"F8.2"`.

**`format_type` codes**

| Code | SPSS name | Description |
|------|-----------|-------------|
| 1 | `A` | String (alphanumeric) |
| 5 | `F` | Standard numeric (fixed decimal) |
| 20 | `DATE` | Date (dd-mmm-yyyy) |
| 21 | `TIME` | Time (hh:mm:ss) |
| 22 | `DATETIME` | Date and time (dd-mmm-yyyy hh:mm:ss) |
| 23 | `ADATE` | Date (mm/dd/yyyy) |
| 24 | `JDATE` | Julian date (yyyyddd) |
| 25 | `DTIME` | Duration / elapsed time (dd hh:mm:ss) |
| 38 | `EDATE` | European date (dd.mm.yyyy) |
| 39 | `SDATE` | Sortable date (yyyy/mm/dd) |
| 41 | `YMDHMS` | ISO-style datetime (yyyy-mm-dd hh:mm:ss) |

Other codes appear in the wild but are less common. The full list is in the [SPSS SAV format specification](https://www.loc.gov/preservation/digital/formats/fdd/fdd000468.shtml).

**`format_class`**

`format_class` is set to `"Date"`, `"Time"`, `"DateTime"`, or `"Duration"` for temporal formats (codes 20–25, 38–39, 41) so you can detect date/time/duration columns without hardcoding the numeric codes. It is `null` for all other formats (numeric, string, etc.).

SPSS `DTIME` values are returned as Polars `Duration("us")`. SPSS stores elapsed
time as floating-point seconds; this mapping preserves its supported
microsecond precision, including negative and multi-day durations. SPSS does
not provide nanosecond precision.

**`value_label` vs `value_labels`**

- `value_label` — the name of the label set as stored in the file (a string like `"labels0"`), useful for identifying which variables share the same label set.
- `value_labels` — the actual mapping of coded values to label strings (the dict you use for display/recoding). This is what you need in practice.

### SPSS Portable (`.por`)

`file_label`, `precision`, and a `variables` list with `name`, `type`, `width`, `format_type`, `format_width`, `format_decimals`, and `label`. No value labels or missing value definitions. `format_type` codes follow the same SPSS numbering as SAV.
