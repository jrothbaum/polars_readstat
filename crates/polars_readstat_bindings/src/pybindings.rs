use num_cpus;
use polars::prelude::*;
use polars_readstat_rs::{
    metadata_json_por_from_source, metadata_por_from_source, read_por_from_source,
    read_sas7bcat_from_source, readstat_batch_iter, readstat_batch_iter_from_source,
    readstat_metadata_json, readstat_scan, readstat_schema, sas_metadata_json_from_meta,
    sas_polars_output, spss_metadata_json_from_meta, spss_polars_output,
    stata_metadata_json_from_meta, stata_polars_output,
    CatalogKey, InMemorySource, InformativeNullColumns, InformativeNullMode, InformativeNullOpts,
    LocalFileSource, ObjectStoreSource, PorWriteOptions, ReadSource, ReadStatFormat as CoreReadStatFormat,
    BadRows, Sas7bdatReader, SasHeader, SasMetadata, SasWriter, ScanOptions, SpssAlignment, SpssHeader,
    SpssMeasure, SpssMetadata, SpssReader,
    SpssValueLabelKey, SpssValueLabelMap, SpssValueLabels,
    SpssVariableAlignments, SpssVariableDisplayWidths, SpssVariableFormat, SpssVariableFormats,
    SpssStringWidths, SpssVariableMeasures, SpssMissingValue, SpssVariableMissingValues,
    SpssWriteColumn, SpssWriteSchema, SpssWriter, merge_informative_null_columns,
    StataHeader, StataMetadata, StataReader, StataWriteColumn, StataWriteSchema, StataWriter,
    PorMetadata, ValueLabels, WriteTarget, XptMetadata,
    XptWriter, write_por_to_destination,
};
use polars_readstat_rs::sas::xpt::{
    read_xpt_metadata_from_source, schema_from_xpt_metadata, xpt_metadata_json_from_source,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use pyo3::wrap_pyfunction;
use pyo3_polars::{PyDataFrame, PyLazyFrame, PySchema};
use std::cmp::min;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::{mpsc, Arc, Mutex};

#[derive(Clone, Copy)]
enum ReadstatFormat {
    Sas,
    SasXpt,
    Stata,
    Spss,
    Por,
}

/// Cached parsed metadata — held privately in Rust, never exposed to Python.
/// Serves both JSON serialisation (for the `metadata` dict path) and DataFrame
/// construction (for the `metadata_df` path).  Opened once, shared across both.
#[derive(Clone)]
enum MetadataInner {
    Spss {
        meta: Arc<SpssMetadata>,
        hdr: Arc<SpssHeader>,
    },
    Stata {
        meta: Arc<StataMetadata>,
        hdr: Arc<StataHeader>,
    },
    Sas {
        meta: Arc<SasMetadata>,
        hdr: Arc<SasHeader>,
    },
    Xpt {
        meta: Arc<XptMetadata>,
    },
    Por {
        meta: Arc<PorMetadata>,
    },
}

impl MetadataInner {
    fn to_json(&self) -> Result<String, String> {
        match self {
            Self::Spss { meta, hdr } => {
                spss_metadata_json_from_meta(meta, hdr).map_err(|e| e.to_string())
            }
            Self::Stata { meta, hdr } => {
                stata_metadata_json_from_meta(meta, hdr).map_err(|e| e.to_string())
            }
            Self::Sas { meta, hdr } => {
                sas_metadata_json_from_meta(meta, hdr).map_err(|e| e.to_string())
            }
            Self::Xpt { meta: _ } => Err("metadata dict cache is not used for XPT".to_string()),
            Self::Por { meta: _ } => Err("metadata dict cache is not used for POR".to_string()),
        }
    }

    fn to_df(&self) -> PyResult<DataFrame> {
        Ok(match self {
            Self::Spss { meta, .. } => meta.metadata_df.clone(),
            Self::Stata { meta, .. } => meta.metadata_df.clone(),
            Self::Sas { meta, .. } => meta.metadata_df.clone(),
            Self::Xpt { meta } => meta.metadata_df.clone(),
            Self::Por { meta } => meta.metadata_df.clone(),
        })
    }
}

/// Builds cached metadata from any [`ReadSource`] — a `LocalFileSource` for
/// the path case behaves identically to the old `Reader::open(path)` calls
/// this replaces, so this is format-agnostic w.r.t. path vs. bytes.
fn build_metadata_inner(source: &Arc<dyn ReadSource>, format: ReadstatFormat) -> PyResult<MetadataInner> {
    match format {
        ReadstatFormat::Spss => {
            let reader = SpssReader::open_source(source.clone())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(MetadataInner::Spss {
                meta: Arc::new(reader.metadata().clone()),
                hdr: Arc::new(reader.header().clone()),
            })
        }
        ReadstatFormat::Stata => {
            let reader = StataReader::open_source(source.clone())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(MetadataInner::Stata {
                meta: Arc::new(reader.metadata().clone()),
                hdr: Arc::new(reader.header().clone()),
            })
        }
        ReadstatFormat::Sas => {
            let reader = Sas7bdatReader::open_source(source.clone())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(MetadataInner::Sas {
                meta: Arc::new(reader.metadata().clone()),
                hdr: Arc::new(reader.header().clone()),
            })
        }
        ReadstatFormat::SasXpt => {
            let meta = read_xpt_metadata_from_source(source.as_ref())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(MetadataInner::Xpt {
                meta: Arc::new(meta),
            })
        }
        ReadstatFormat::Por => {
            let meta = metadata_por_from_source(source.as_ref())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            Ok(MetadataInner::Por {
                meta: Arc::new(meta),
            })
        }
    }
}

fn detect_format(path: &str) -> PyResult<ReadstatFormat> {
    let ext = Path::new(path)
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .ok_or_else(|| PyValueError::new_err("missing file extension"))?;

    match ext.as_str() {
        "sas7bdat" | "sas7bcat" => Ok(ReadstatFormat::Sas),
        "xpt" | "xpt5" | "xpt8" => Ok(ReadstatFormat::SasXpt),
        "dta" => Ok(ReadstatFormat::Stata),
        "sav" | "zsav" => Ok(ReadstatFormat::Spss),
        "por" => Ok(ReadstatFormat::Por),
        _ => Err(PyValueError::new_err("unknown file extension")),
    }
}

/// Maps this crate's local format enum to the vendored crate's own
/// `ReadStatFormat`, used by its format-agnostic, `ReadSource`-based
/// entry points. Returns `None` for `Por`, which has no variant there
/// (POR is always handled through its own dedicated, non-chunked functions).
fn to_core_format(format: ReadstatFormat) -> Option<CoreReadStatFormat> {
    match format {
        ReadstatFormat::Sas => Some(CoreReadStatFormat::Sas),
        ReadstatFormat::SasXpt => Some(CoreReadStatFormat::SasXpt),
        ReadstatFormat::Stata => Some(CoreReadStatFormat::Stata),
        ReadstatFormat::Spss => Some(CoreReadStatFormat::Spss),
        ReadstatFormat::Por => None,
    }
}

/// Builds the `ReadSource` for a `path`/`data`/`storage_options` combination
/// — the same three-way branch every entry point that can read from bytes
/// or cloud storage needs. `path` is used as a real filesystem path only in
/// the third case; in the other two it's just the filename-shaped hint
/// format detection already used (see `detect_format`). Returns
/// `(source, uses_custom_source)`, where the second element is `true`
/// whenever the path-only fast paths (`readstat_schema`,
/// `readstat_batch_iter`, `readstat_metadata_json`) can't be used, matching
/// `PyPolarsReadstat::uses_custom_source`'s meaning.
fn build_source(
    path: &str,
    data: Option<Vec<u8>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<(Arc<dyn ReadSource>, bool)> {
    if let Some(bytes) = data {
        return Ok((Arc::new(InMemorySource::new(bytes)), true));
    }
    // Any URL-shaped path (s3://, gs://, az://, abfs[s]://, adl://, ...) —
    // `ObjectStoreSource::from_url` does the real scheme dispatch/validation
    // via `object_store::parse_url_opts`; this is just "does it look like a
    // URL, not a local path" so we know which `ReadSource` to build.
    if path.contains("://") {
        let source = ObjectStoreSource::from_url(path, storage_options.unwrap_or_default())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        return Ok((Arc::new(source), true));
    }
    Ok((Arc::new(LocalFileSource::new(path)), false))
}

/// Write-side counterpart of `build_source`: any URL-shaped path is routed
/// to a cloud `WriteTarget` (same `storage_options`/scheme dispatch as
/// reads); everything else is a local file, unchanged from before.
fn build_write_target(
    path: &str,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<WriteTarget> {
    if path.contains("://") {
        return WriteTarget::from_url(path, storage_options.unwrap_or_default())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()));
    }
    Ok(WriteTarget::local(path))
}

fn ensure_extension(path: &str, allowed: &[&str]) -> PyResult<()> {
    let ext = Path::new(path)
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .ok_or_else(|| PyValueError::new_err("missing file extension"))?;

    if allowed.iter().any(|e| e.eq_ignore_ascii_case(&ext)) {
        Ok(())
    } else {
        Err(PyValueError::new_err("unknown file extension"))
    }
}

#[derive(Clone)]
struct ParsedCompressOptions {
    opts: polars_readstat_rs::CompressOptionsLite,
    infer_compress_length: Option<usize>,
}

fn parse_compress_opts(compress: Option<&Bound<PyDict>>) -> PyResult<ParsedCompressOptions> {
    let mut opts = polars_readstat_rs::CompressOptionsLite::default();
    let mut infer_compress_length: Option<usize> = None;

    if let Some(dict) = compress {
        if let Ok(Some(v)) = dict.get_item("enabled") {
            opts.enabled = v.extract::<bool>()?;
        }
        if let Ok(Some(v)) = dict.get_item("cols") {
            opts.cols = v.extract::<Option<Vec<String>>>()?;
        }
        if let Ok(Some(v)) = dict.get_item("compress_numeric") {
            opts.compress_numeric = v.extract::<bool>()?;
        }
        if let Ok(Some(v)) = dict.get_item("datetime_to_date") {
            opts.datetime_to_date = v.extract::<bool>()?;
        }
        if let Ok(Some(v)) = dict.get_item("string_to_numeric") {
            opts.string_to_numeric = v.extract::<bool>()?;
        }
        if let Ok(Some(v)) = dict.get_item("infer_compress_length") {
            infer_compress_length = v.extract::<Option<usize>>()?;
        }
    }

    Ok(ParsedCompressOptions {
        opts,
        infer_compress_length,
    })
}

fn parse_informative_null_opts(d: Option<&Bound<PyDict>>) -> PyResult<Option<InformativeNullOpts>> {
    let dict = match d {
        Some(d) => d,
        None => return Ok(None),
    };

    let columns = if let Ok(Some(v)) = dict.get_item("columns") {
        if let Ok(s) = v.extract::<String>() {
            if s == "all" {
                InformativeNullColumns::All
            } else {
                return Err(PyValueError::new_err(format!(
                    "informative_nulls columns: expected 'all' or list of strings, got '{s}'"
                )));
            }
        } else {
            InformativeNullColumns::Selected(v.extract::<Vec<String>>()?)
        }
    } else {
        InformativeNullColumns::All
    };

    let suffix = if let Ok(Some(v)) = dict.get_item("suffix") {
        v.extract::<String>()?
    } else {
        "_null".to_string()
    };

    let mode = if let Ok(Some(v)) = dict.get_item("mode") {
        let s = v.extract::<String>()?;
        match s.as_str() {
            "separate_column" => InformativeNullMode::SeparateColumn { suffix },
            "struct" => InformativeNullMode::Struct,
            "merged_string" => InformativeNullMode::MergedString,
            other => {
                return Err(PyValueError::new_err(format!(
                    "informative_nulls mode: expected 'separate_column', 'struct', or 'merged_string', got '{other}'"
                )))
            }
        }
    } else {
        InformativeNullMode::SeparateColumn { suffix }
    };

    let use_value_labels = if let Ok(Some(v)) = dict.get_item("use_value_labels") {
        v.extract::<bool>()?
    } else {
        true
    };

    Ok(Some(InformativeNullOpts {
        columns,
        mode,
        use_value_labels,
    }))
}

fn parse_bad_rows(s: Option<&str>) -> PyResult<BadRows> {
    match s {
        None | Some("error") => Ok(BadRows::Error),
        Some("null") => Ok(BadRows::Null),
        Some(other) => Err(PyValueError::new_err(format!(
            "bad_rows: expected 'error' or 'null', got '{other}'"
        ))),
    }
}

/// Reads a full `DataFrame` from any `ReadSource` — a `LocalFileSource` for
/// the path case behaves identically to the old `Reader::open(path)` calls
/// this replaces, so this is format-agnostic w.r.t. path vs. bytes. `format`
/// is passed explicitly rather than sniffed here, since a bytes-backed
/// source has no path to sniff from (callers already have it either way,
/// via `detect_format` or `PyPolarsReadstat.format`).
fn read_df_with_options(
    source: Arc<dyn ReadSource>,
    format: ReadstatFormat,
    threads: Option<usize>,
    missing_string_as_null: bool,
    value_labels_as_strings: bool,
    columns: Option<Vec<String>>,
    n_rows: Option<usize>,
    informative_nulls: Option<InformativeNullOpts>,
    bad_rows: BadRows,
) -> PyResult<DataFrame> {
    let df = match format {
        ReadstatFormat::Sas => {
            let mut reader = Sas7bdatReader::open_source(source)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            reader.set_bad_rows(bad_rows);
            let mut builder = reader
                .read()
                .missing_string_as_null(missing_string_as_null)
                .informative_nulls(informative_nulls);
            if let Some(cols) = columns.clone() {
                builder = builder.with_columns(cols);
            }
            if let Some(limit) = n_rows {
                builder = builder.with_limit(limit);
            }
            if let Some(n) = threads {
                builder = builder.with_n_threads(n);
            }
            builder
                .finish()
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
        }
        ReadstatFormat::SasXpt => {
            let iter = readstat_batch_iter_from_source(
                source,
                CoreReadStatFormat::SasXpt,
                Some(ScanOptions {
                    missing_string_as_null: Some(missing_string_as_null),
                    threads,
                    ..Default::default()
                }),
                columns,
                n_rows,
                None,
            )
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            let mut out: Option<DataFrame> = None;
            for batch in iter {
                let df = batch.map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                if let Some(acc) = out.as_mut() {
                    acc.vstack_mut(&df)
                        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                } else {
                    out = Some(df);
                }
            }
            out.unwrap_or_else(DataFrame::empty)
        }
        ReadstatFormat::Stata => {
            let reader = StataReader::open_source(source)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            let mut builder = reader
                .read()
                .missing_string_as_null(missing_string_as_null)
                .value_labels_as_strings(value_labels_as_strings)
                .informative_nulls(informative_nulls);
            if let Some(cols) = columns.clone() {
                builder = builder.with_columns(cols);
            }
            if let Some(limit) = n_rows {
                builder = builder.with_limit(limit);
            }
            if let Some(n) = threads {
                builder = builder.with_n_threads(n);
            }
            builder
                .finish()
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
        }
        ReadstatFormat::Spss => {
            let reader = SpssReader::open_source(source)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            let mut builder = reader
                .read()
                .missing_string_as_null(missing_string_as_null)
                .value_labels_as_strings(value_labels_as_strings)
                .informative_nulls(informative_nulls);
            if let Some(cols) = columns {
                builder = builder.with_columns(cols);
            }
            if let Some(limit) = n_rows {
                builder = builder.with_limit(limit);
            }
            if let Some(n) = threads {
                builder = builder.with_n_threads(n);
            }
            builder
                .finish()
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
        }
        ReadstatFormat::Por => {
            let (_, df) = read_por_from_source(source.as_ref())
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            let mut df = if let Some(cols) = columns {
                df.select(cols)
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            } else {
                df
            };
            if let Some(limit) = n_rows {
                df = df.head(Some(limit));
            }
            df
        }
    };
    Ok(df)
}

/// `source`/`format` counterpart of the old `path`-based version — see
/// `read_df_with_options` for why the source is now explicit rather than a
/// path to open.
fn infer_compressed_schema_and_cast_map(
    source: Arc<dyn ReadSource>,
    format: ReadstatFormat,
    threads: Option<usize>,
    missing_string_as_null: bool,
    value_labels_as_strings: bool,
    columns: Option<Vec<String>>,
    compress_opts: &polars_readstat_rs::CompressOptionsLite,
    infer_compress_length: Option<usize>,
    informative_nulls: Option<InformativeNullOpts>,
    bad_rows: BadRows,
) -> PyResult<(Schema, HashMap<String, DataType>)> {
    let probe_df = read_df_with_options(
        source,
        format,
        threads,
        missing_string_as_null,
        value_labels_as_strings,
        columns,
        infer_compress_length,
        informative_nulls,
        bad_rows,
    )?;
    let compressed = polars_readstat_rs::compress_df_if_enabled(&probe_df, compress_opts)
        .map_err(PyRuntimeError::new_err)?;

    let mut schema = Schema::with_capacity(compressed.width());
    let mut cast_map = HashMap::with_capacity(compressed.width());
    for col in compressed.columns() {
        let name = col.name().as_str().to_string();
        let dtype = col.dtype().clone();
        schema.with_column(name.as_str().into(), dtype.clone());
        cast_map.insert(name, dtype);
    }
    Ok((schema, cast_map))
}

fn cast_df_to_dtypes(df: &DataFrame, cast_map: &HashMap<String, DataType>) -> PyResult<DataFrame> {
    let mut out_cols: Vec<Column> = Vec::with_capacity(df.width());
    for col in df.columns() {
        let name = col.name().as_str();
        match cast_map.get(name) {
            Some(target_dtype) if col.dtype() != target_dtype => {
                let casted = col
                    .as_materialized_series()
                    .cast(target_dtype)
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                out_cols.push(casted.into_column());
            }
            _ => out_cols.push(col.clone()),
        }
    }
    DataFrame::new_infer_height(out_cols).map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

fn append_row_index_schema(schema: &mut Schema, name: &str) -> PyResult<()> {
    use polars::prelude::IdxSize;

    if schema.get(name).is_some() {
        return Err(PyRuntimeError::new_err(format!(
            "row_index_name '{name}' collides with existing column"
        )));
    }
    let idx_dtype = if std::mem::size_of::<IdxSize>() == std::mem::size_of::<u32>() {
        DataType::UInt32
    } else {
        DataType::UInt64
    };
    schema.with_column(name.into(), idx_dtype);
    Ok(())
}

/// Read a `.sas7bcat` format catalog and return it as a Python dict.
///
/// Returns ``dict[str, dict[float | str, str]]``:
/// outer key is the format name (uppercase, no trailing dot),
/// inner dict maps each code (float for numeric, str for character) to its label.
/// The catch-all label a format assigns to missing/tagged-missing values
/// (`.`, `.A`-`.Z`) is keyed by `float('nan')`, matching pyreadstat.
#[pyfunction]
#[pyo3(signature = (path, data=None, storage_options=None))]
fn read_sas7bcat_rs(
    py: Python<'_>,
    path: String,
    data: Option<Vec<u8>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<Py<PyAny>> {
    let (source, _) = build_source(&path, data, storage_options)?;
    let catalog =
        read_sas7bcat_from_source(source.as_ref()).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    let outer = PyDict::new(py);
    for (fmt_name, entries) in catalog {
        let inner = PyDict::new(py);
        for (key, label) in entries {
            let py_key: Py<PyAny> = match key {
                CatalogKey::Numeric(v) => v.into_pyobject(py).map_err(|e| PyRuntimeError::new_err(e.to_string()))?.into(),
                CatalogKey::Text(s) => s.into_pyobject(py).map_err(|e| PyRuntimeError::new_err(e.to_string()))?.into(),
                CatalogKey::Missing(Some(tag)) => tag.to_string().into_pyobject(py).map_err(|e| PyRuntimeError::new_err(e.to_string()))?.into(),
                CatalogKey::Missing(None) => f64::NAN.into_pyobject(py).map_err(|e| PyRuntimeError::new_err(e.to_string()))?.into(),
            };
            inner.set_item(py_key, label)?;
        }
        outer.set_item(fmt_name, inner)?;
    }
    Ok(outer.into())
}

#[pymodule]
pub fn polars_readstat_bindings(m: &Bound<PyModule>) -> PyResult<()> {
    m.add_class::<PyPolarsReadstat>()?;
    m.add_function(wrap_pyfunction!(readstat_schema_rs, m)?)?;
    m.add_function(wrap_pyfunction!(readstat_metadata_json_rs, m)?)?;
    m.add_function(wrap_pyfunction!(read_readstat_rs, m)?)?;
    m.add_function(wrap_pyfunction!(sink_stata, m)?)?;
    m.add_function(wrap_pyfunction!(write_stata, m)?)?;
    m.add_function(wrap_pyfunction!(write_spss, m)?)?;
    m.add_function(wrap_pyfunction!(write_spss_from_df_rs, m)?)?;
    m.add_function(wrap_pyfunction!(write_stata_from_df_rs, m)?)?;
    m.add_function(wrap_pyfunction!(write_xpt, m)?)?;
    m.add_function(wrap_pyfunction!(write_xpt_from_df_rs, m)?)?;
    m.add_function(wrap_pyfunction!(write_por, m)?)?;
    m.add_function(wrap_pyfunction!(write_por_from_df_rs, m)?)?;
    m.add_function(wrap_pyfunction!(scan_por_rs, m)?)?;
    m.add_function(wrap_pyfunction!(por_metadata_json_rs, m)?)?;
    m.add_function(wrap_pyfunction!(write_sas_csv_import, m)?)?;
    m.add_function(wrap_pyfunction!(scan_readstat_rs, m)?)?;
    m.add_function(wrap_pyfunction!(read_sas7bcat_rs, m)?)?;
    Ok(())
}

#[pyclass]
pub struct PyPolarsReadstat {
    path: String,
    format: ReadstatFormat,
    source: Arc<dyn ReadSource>,
    /// True whenever `source` isn't a plain local path (bytes or an S3 URL)
    /// — those need the generic `ReadSource`-based schema/metadata/streaming
    /// path (`schema_from_source`, `readstat_batch_iter_from_source`)
    /// instead of the path-only fast paths (`readstat_schema`,
    /// `readstat_batch_iter`), which do their own `File::open`/`fs::metadata`
    /// on the literal path string.
    uses_custom_source: bool,
    /// Rows per batch; `None` lets the reader pick a size from the file's row width.
    batch_size: Option<usize>,
    threads: usize,
    missing_string_as_null: bool,
    value_labels_as_strings: bool,
    preserve_order: bool,
    row_index_name: Option<String>,
    with_columns: Option<Vec<String>>,
    compress_opts: polars_readstat_rs::CompressOptionsLite,
    infer_compress_length: Option<usize>,
    inferred_schema: Option<Schema>,
    inferred_cast_map: Option<HashMap<String, DataType>>,
    n_rows: Option<usize>,
    iter: Option<Mutex<polars_readstat_rs::ReadstatBatchIter>>,
    informative_nulls: Option<InformativeNullOpts>,
    bad_rows: BadRows,
    cached_metadata: Option<MetadataInner>,
}

#[pymethods]
impl PyPolarsReadstat {
    #[new]
    #[pyo3(signature = (path, size_hint, n_rows, threads, missing_string_as_null, value_labels_as_strings=false, preserve_order=false, compress=None, informative_nulls=None, row_index_name=None, data=None, storage_options=None, bad_rows=None))]
    #[allow(clippy::too_many_arguments)]
    fn new_source(
        path: String,
        size_hint: Option<usize>,
        n_rows: Option<usize>,
        threads: Option<usize>,
        missing_string_as_null: bool,
        value_labels_as_strings: bool,
        preserve_order: bool,
        compress: Option<&Bound<PyDict>>,
        informative_nulls: Option<&Bound<PyDict>>,
        row_index_name: Option<String>,
        data: Option<Vec<u8>>,
        storage_options: Option<HashMap<String, String>>,
        bad_rows: Option<String>,
    ) -> PyResult<Self> {
        let bad_rows = parse_bad_rows(bad_rows.as_deref())?;
        let max_useful_threads = num_cpus::get_physical();
        // Polars' own engine (predicate evaluation, pipeline scheduling, ...)
        // runs concurrently with our decode threads once there's downstream
        // work (a filter, etc.), using its own thread pool sized to
        // `polars_threads`. Reserve half of that for it by default.
        let polars_threads = polars_core::runtime::THREAD_POOL
            .current_num_threads()
            .max(1);
        let budget = (polars_threads / 2).max(1);
        let threads = match threads {
            // No explicit request: use the reserved budget.
            None => budget,
            // An explicit request that mirrors or exceeds polars' own
            // thread count almost never means "and also starve polars for
            // CPU" — it's usually just someone passing `pl.thread_pool_size()`
            // through. Treat that the same as no request.
            Some(t) if t >= polars_threads => budget,
            // A genuinely smaller explicit request already leaves room —
            // honor it as-is, still capped at the physical core count.
            Some(t) => min(t, max_useful_threads),
        };

        // `path` doubles as a filename-shaped hint for format detection when
        // `data`/`storage_options` is given — it never needs to exist on
        // disk in that case.
        let format = detect_format(&path)?;
        let (source, uses_custom_source) = build_source(&path, data, storage_options)?;
        let batch_size = size_hint.map(|n| n.max(1));
        let parsed_compress = parse_compress_opts(compress)?;
        let parsed_informative_nulls = parse_informative_null_opts(informative_nulls)?;

        Ok(Self {
            path,
            format,
            source,
            uses_custom_source,
            batch_size,
            threads,
            missing_string_as_null,
            value_labels_as_strings,
            preserve_order,
            row_index_name,
            with_columns: None,
            compress_opts: parsed_compress.opts,
            infer_compress_length: parsed_compress.infer_compress_length,
            inferred_schema: None,
            inferred_cast_map: None,
            n_rows,
            iter: None,
            informative_nulls: parsed_informative_nulls,
            bad_rows,
            cached_metadata: None,
        })
    }

    fn schema(&mut self) -> PyResult<PySchema> {
        if self.compress_opts.enabled {
            self.ensure_inferred_compress_schema()?;
            if let Some(schema) = self.inferred_schema.as_ref() {
                let mut schema = schema.clone();
                if let Some(ref name) = self.row_index_name {
                    append_row_index_schema(&mut schema, name.as_str())?;
                }
                return Ok(PySchema(Arc::new(schema)));
            }
        }

        if self.uses_custom_source {
            let schema = self.schema_from_source()?;
            return Ok(PySchema(Arc::new(schema)));
        }

        let opts = ScanOptions {
            threads: Some(self.threads),
            chunk_size: self.batch_size,
            missing_string_as_null: Some(self.missing_string_as_null),
            value_labels_as_strings: Some(self.value_labels_as_strings),
            preserve_order: Some(self.preserve_order),
            row_index_name: self.row_index_name.clone(),
            informative_nulls: self.informative_nulls.clone(),
            ..Default::default()
        };
        let schema = readstat_schema(&self.path, Some(opts), None)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(PySchema(schema))
    }

    fn set_with_columns(&mut self, columns: Vec<String>) {
        self.with_columns = Some(columns);
    }

    fn next(&mut self) -> PyResult<Option<PyDataFrame>> {
        if self.n_rows == Some(0) {
            return Ok(None);
        }

        if self.iter.is_none() {
            self.start_stream()?;
        }

        let result: Result<Option<DataFrame>, String> =
            Python::attach(|py| py.detach(|| self.next_batch()));

        match result {
            Ok(Some(df)) => {
                let out = if self.compress_opts.enabled {
                    self.ensure_inferred_compress_schema()?;
                    if let Some(cast_map) = self.inferred_cast_map.as_ref() {
                        cast_df_to_dtypes(&df, cast_map)?
                    } else {
                        df
                    }
                } else {
                    df
                };
                Ok(Some(PyDataFrame(out)))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(PyRuntimeError::new_err(e)),
        }
    }

    fn get_metadata(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let json = if let Some(ref inner) = self.cached_metadata {
            inner.to_json().map_err(PyValueError::new_err)?
        } else if self.uses_custom_source {
            match self.format {
                ReadstatFormat::SasXpt => xpt_metadata_json_from_source(self.source.as_ref())
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
                ReadstatFormat::Por => metadata_json_por_from_source(self.source.as_ref())
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
                _ => build_metadata_inner(&self.source, self.format)?
                    .to_json()
                    .map_err(PyValueError::new_err)?,
            }
        } else {
            readstat_metadata_json(&self.path, None).map_err(PyValueError::new_err)?
        };
        let json_mod = py.import("json")?;
        let obj = json_mod.call_method1("loads", (json,))?;
        Ok(obj.unbind())
    }

    fn get_metadata_df(&mut self) -> PyResult<PyDataFrame> {
        let inner = if let Some(ref inner) = self.cached_metadata {
            inner.clone()
        } else {
            let inner = build_metadata_inner(&self.source, self.format)?;
            self.cached_metadata = Some(inner.clone());
            inner
        };
        Ok(PyDataFrame(inner.to_df()?))
    }

    fn get_column_info(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let md_obj = self.get_metadata(py)?;
        let md = md_obj.bind(py).cast::<PyDict>()?;
        if let Ok(Some(cols)) = md.get_item("columns") {
            return Ok(cols.unbind());
        }
        if let Ok(Some(vars)) = md.get_item("variables") {
            return Ok(vars.unbind());
        }
        Err(PyValueError::new_err("No columns/variables in metadata"))
    }

    fn get_file_info(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let md_obj = self.get_metadata(py)?;
        let md = md_obj.bind(py).cast::<PyDict>()?;
        let info = PyDict::new(py);

        if let Ok(Some(rows)) = md.get_item("row_count") {
            info.set_item("rows", rows)?;
        }
        if let Ok(Some(cols)) = md.get_item("column_count") {
            info.set_item("columns", cols)?;
        } else if let Ok(Some(cols)) = md.get_item("columns") {
            let cols = cols.cast::<PyList>()?;
            info.set_item("columns", cols.len())?;
        } else if let Ok(Some(vars)) = md.get_item("variables") {
            let vars = vars.cast::<PyList>()?;
            info.set_item("columns", vars.len())?;
        }
        if let Ok(Some(encoding)) = md.get_item("encoding") {
            info.set_item("encoding", encoding)?;
        }
        if let Ok(Some(compression)) = md.get_item("compression") {
            info.set_item("compression", compression)?;
        }
        if let Ok(Some(creator)) = md.get_item("creator") {
            info.set_item("creator", creator)?;
        }
        if let Ok(Some(creator_proc)) = md.get_item("creator_proc") {
            info.set_item("creator_proc", creator_proc)?;
        }

        Ok(info.into_any().unbind())
    }
}

impl PyPolarsReadstat {
    fn ensure_inferred_compress_schema(&mut self) -> PyResult<()> {
        if !self.compress_opts.enabled || self.inferred_schema.is_some() {
            return Ok(());
        }

        let infer_rows = match self.infer_compress_length {
            Some(n) => Some(match self.n_rows {
                Some(limit) => n.min(limit),
                None => n,
            }),
            None => self.n_rows,
        };

        let (schema, cast_map) = infer_compressed_schema_and_cast_map(
            self.source.clone(),
            self.format,
            Some(self.threads),
            self.missing_string_as_null,
            self.value_labels_as_strings,
            self.with_columns.clone(),
            &self.compress_opts,
            infer_rows,
            self.informative_nulls.clone(),
            self.bad_rows,
        )?;
        self.inferred_schema = Some(schema);
        self.inferred_cast_map = Some(cast_map);
        Ok(())
    }

    fn start_stream(&mut self) -> PyResult<()> {
        let opts = ScanOptions {
            threads: Some(self.threads),
            chunk_size: self.batch_size,
            missing_string_as_null: Some(self.missing_string_as_null),
            value_labels_as_strings: Some(self.value_labels_as_strings),
            preserve_order: Some(self.preserve_order),
            row_index_name: self.row_index_name.clone(),
            informative_nulls: self.informative_nulls.clone(),
            bad_rows: Some(self.bad_rows),
            ..Default::default()
        };
        let iter = if self.uses_custom_source {
            let core_format = to_core_format(self.format).ok_or_else(|| {
                PyRuntimeError::new_err(
                    "streaming from in-memory bytes is not supported for this format",
                )
            })?;
            readstat_batch_iter_from_source(
                self.source.clone(),
                core_format,
                Some(opts),
                self.with_columns.clone(),
                self.n_rows,
                self.batch_size,
            )
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
        } else {
            readstat_batch_iter(
                &self.path,
                Some(opts),
                None, // auto-detect from file extension
                self.with_columns.clone(),
                self.n_rows,
                self.batch_size,
            )
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
        };
        self.iter = Some(Mutex::new(iter));
        Ok(())
    }

    fn schema_from_source(&self) -> PyResult<Schema> {
        let schema = match self.format {
            ReadstatFormat::Sas => {
                let reader = Sas7bdatReader::open_source(self.source.clone())
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                sas_polars_output::schema_from_sas_metadata(
                    reader.metadata(),
                    self.informative_nulls.as_ref(),
                    self.row_index_name.as_deref(),
                )
            }
            ReadstatFormat::Stata => {
                let reader = StataReader::open_source(self.source.clone())
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                stata_polars_output::schema_from_stata_metadata(
                    reader.metadata(),
                    self.value_labels_as_strings,
                    self.informative_nulls.as_ref(),
                    self.row_index_name.as_deref(),
                )
            }
            ReadstatFormat::Spss => {
                let reader = SpssReader::open_source(self.source.clone())
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                spss_polars_output::schema_from_spss_metadata(
                    reader.metadata(),
                    self.value_labels_as_strings,
                    self.informative_nulls.as_ref(),
                    self.row_index_name.as_deref(),
                )
            }
            ReadstatFormat::SasXpt => {
                let meta = read_xpt_metadata_from_source(self.source.as_ref())
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                schema_from_xpt_metadata(
                    &meta,
                    self.with_columns.as_deref(),
                    self.row_index_name.as_deref(),
                )
            }
            ReadstatFormat::Por => {
                let meta = metadata_por_from_source(self.source.as_ref())
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                Ok(polars_readstat_rs::schema_from_por_metadata(&meta))
            }
        };
        schema.map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn next_batch(&mut self) -> Result<Option<DataFrame>, String> {
        let iter = self.iter.as_ref().ok_or("stream not initialized")?;
        let mut iter = iter.lock().map_err(|_| "iter mutex poisoned".to_string())?;
        match iter.next() {
            Some(Ok(df)) => Ok(Some(df)),
            Some(Err(e)) => Err(e.to_string()),
            None => Ok(None),
        }
    }
}

#[pyfunction]
#[pyo3(signature = (
    path,
    threads=None,
    chunk_size=None,
    missing_string_as_null=false,
    value_labels_as_strings=false,
    preserve_order=false,
    compress=None,
    informative_nulls=None,
    row_index_name=None,
    bad_rows=None
))]
#[allow(clippy::too_many_arguments)]
fn scan_readstat_rs(
    path: String,
    threads: Option<usize>,
    chunk_size: Option<usize>,
    missing_string_as_null: bool,
    value_labels_as_strings: bool,
    preserve_order: bool,
    compress: Option<&Bound<PyDict>>,
    informative_nulls: Option<&Bound<PyDict>>,
    row_index_name: Option<String>,
    bad_rows: Option<String>,
) -> PyResult<PyLazyFrame> {
    let bad_rows = parse_bad_rows(bad_rows.as_deref())?;
    let parsed_compress = parse_compress_opts(compress)?;
    let parsed_informative_nulls = parse_informative_null_opts(informative_nulls)?;
    let opts = ScanOptions {
        threads,
        chunk_size,
        missing_string_as_null: Some(missing_string_as_null),
        value_labels_as_strings: Some(value_labels_as_strings),
        preserve_order: Some(preserve_order),
        row_index_name,
        informative_nulls: parsed_informative_nulls,
        compress_opts: parsed_compress.opts,
        bad_rows: Some(bad_rows),
        ..Default::default()
    };
    let lf = readstat_scan(&path, Some(opts), None)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    Ok(PyLazyFrame(lf))
}

#[pyfunction]
#[pyo3(signature = (
    path,
    threads=None,
    chunk_size=None,
    missing_string_as_null=false,
    value_labels_as_strings=false,
    preserve_order=false,
    compress=None,
    informative_nulls=None,
    row_index_name=None
))]
fn readstat_schema_rs(
    path: String,
    threads: Option<usize>,
    chunk_size: Option<usize>,
    missing_string_as_null: bool,
    value_labels_as_strings: bool,
    preserve_order: bool,
    compress: Option<&Bound<PyDict>>,
    informative_nulls: Option<&Bound<PyDict>>,
    row_index_name: Option<String>,
) -> PyResult<PySchema> {
    let parsed_compress = parse_compress_opts(compress)?;
    let parsed_informative_nulls = parse_informative_null_opts(informative_nulls)?;
    if parsed_compress.opts.enabled {
        let format = detect_format(&path)?;
        let source: Arc<dyn ReadSource> = Arc::new(LocalFileSource::new(&path));
        let (schema, _) = infer_compressed_schema_and_cast_map(
            source,
            format,
            threads,
            missing_string_as_null,
            value_labels_as_strings,
            None,
            &parsed_compress.opts,
            parsed_compress.infer_compress_length,
            parsed_informative_nulls,
            BadRows::Error,
        )?;
        let mut schema = schema;
        if let Some(ref name) = row_index_name {
            append_row_index_schema(&mut schema, name.as_str())?;
        }
        return Ok(PySchema(Arc::new(schema)));
    }
    let opts = ScanOptions {
        threads,
        chunk_size,
        missing_string_as_null: Some(missing_string_as_null),
        value_labels_as_strings: Some(value_labels_as_strings),
        preserve_order: Some(preserve_order),
        row_index_name,
        informative_nulls: parsed_informative_nulls,
        compress_opts: parsed_compress.opts,
        ..Default::default()
    };
    let schema = readstat_schema(&path, Some(opts), None)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    Ok(PySchema(schema))
}

#[pyfunction]
fn readstat_metadata_json_rs(path: String) -> PyResult<String> {
    readstat_metadata_json(&path, None).map_err(PyValueError::new_err)
}

#[pyfunction]
#[pyo3(signature = (
    path,
    threads=None,
    missing_string_as_null=false,
    value_labels_as_strings=false,
    columns=None,
    compress=None,
    informative_nulls=None
))]
fn read_readstat_rs(
    path: String,
    threads: Option<usize>,
    missing_string_as_null: bool,
    value_labels_as_strings: bool,
    columns: Option<Vec<String>>,
    compress: Option<&Bound<PyDict>>,
    informative_nulls: Option<&Bound<PyDict>>,
) -> PyResult<PyDataFrame> {
    let parsed_compress = parse_compress_opts(compress)?;
    let parsed_informative_nulls = parse_informative_null_opts(informative_nulls)?;
    let format = detect_format(&path)?;
    let source: Arc<dyn ReadSource> = Arc::new(LocalFileSource::new(&path));
    let df = read_df_with_options(
        source.clone(),
        format,
        threads,
        missing_string_as_null,
        value_labels_as_strings,
        columns.clone(),
        None,
        parsed_informative_nulls.clone(),
        BadRows::Error,
    )?;
    let out = if parsed_compress.opts.enabled {
        let (_, cast_map) = infer_compressed_schema_and_cast_map(
            source,
            format,
            threads,
            missing_string_as_null,
            value_labels_as_strings,
            columns,
            &parsed_compress.opts,
            parsed_compress.infer_compress_length,
            parsed_informative_nulls,
            BadRows::Error,
        )?;
        cast_df_to_dtypes(&df, &cast_map)?
    } else {
        df
    };
    Ok(PyDataFrame(out))
}

#[pyfunction]
#[pyo3(signature = (
    df,
    path,
    compress,
    threads,
    value_labels,
    variable_labels,
    variable_format,
    storage_options=None
))]
fn write_stata(
    df: PyDataFrame,
    path: String,
    compress: Option<bool>,
    threads: Option<usize>,
    value_labels: Option<&Bound<PyDict>>,
    variable_labels: Option<&Bound<PyDict>>,
    variable_format: Option<&Bound<PyDict>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["dta"])?;
    let mut writer = StataWriter::with_destination(build_write_target(&path, storage_options)?);
    if let Some(enable) = compress {
        writer = writer.with_compress(enable);
    }
    if let Some(n) = threads {
        writer = writer.with_n_threads(n);
    }
    if let Some(labels) = value_labels {
        writer = writer.with_value_labels(parse_stata_value_labels(labels)?);
    }
    if let Some(labels) = variable_labels {
        writer = writer.with_variable_labels(parse_stata_variable_labels(labels)?);
    }
    if let Some(formats) = variable_format {
        writer = writer.with_variable_formats(parse_stata_variable_formats(formats)?);
    }
    writer
        .write_df(&df.0)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

const DTA_MAX_STR: usize = 2045;

#[pyfunction]
#[pyo3(signature = (
    lf,
    path,
    compress=None,
    threads=None,
    value_labels=None,
    variable_labels=None,
    batch_size=None,
    preserve_order=true,
    storage_options=None
))]
fn sink_stata(
    lf: PyLazyFrame,
    path: String,
    compress: Option<bool>,
    threads: Option<usize>,
    value_labels: Option<&Bound<PyDict>>,
    variable_labels: Option<&Bound<PyDict>>,
    batch_size: Option<usize>,
    preserve_order: bool,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["dta"])?;
    if compress.unwrap_or(false) {
        return Err(PyValueError::new_err(
            "sink_stata does not currently support compress=True; use write_readstat for compressed writes",
        ));
    }

    let mut writer = StataWriter::with_destination(build_write_target(&path, storage_options)?);
    if let Some(n) = threads {
        writer = writer.with_n_threads(n);
    }
    if let Some(labels) = value_labels {
        writer = writer.with_value_labels(parse_stata_value_labels(labels)?);
    }
    if let Some(labels) = variable_labels {
        writer = writer.with_variable_labels(parse_stata_variable_labels(labels)?);
    }

    let chunk_size = batch_size.and_then(NonZeroUsize::new);
    let schema_ref =
        lf.0.clone()
            .collect_schema()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    // Pre-pass over batches to determine String widths and reject strL-only cases.
    let width_map = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    for (name, dtype) in schema_ref.iter() {
        if matches!(dtype, DataType::String) {
            width_map
                .lock()
                .map_err(|_| PyRuntimeError::new_err("width map mutex poisoned"))?
                .insert(name.as_str().to_string(), 1);
        }
    }
    let width_map_for_prepass = Arc::clone(&width_map);
    let prepass = lf
        .0
        .clone()
        .sink_batches(
            PlanCallback::new(move |df: DataFrame| {
                let mut width_guard = width_map_for_prepass.lock().map_err(|_| {
                    PolarsError::ComputeError("width map mutex poisoned".into())
                })?;
                for col in df.columns() {
                    let series = col.as_materialized_series();
                    if !matches!(series.dtype(), DataType::String) {
                        continue;
                    }
                    let name = series.name().as_str().to_string();
                    let utf8 = series.str()?;
                    let current = width_guard.entry(name.clone()).or_insert(1);
                    for opt in utf8.iter() {
                        if let Some(s) = opt {
                            if s.as_bytes().iter().any(|b| *b == 0) || s.ends_with(' ') {
                                return Err(PolarsError::ComputeError(
                                    format!(
                                        "streaming Stata sink does not support strL-required data (column '{}')",
                                        name
                                    )
                                    .into(),
                                ));
                            }
                            let width = s.as_bytes().len().max(1);
                            if width > DTA_MAX_STR {
                                return Err(PolarsError::ComputeError(
                                    format!(
                                        "streaming Stata sink does not support strings > {} bytes (column '{}')",
                                        DTA_MAX_STR, name
                                    )
                                    .into(),
                                ));
                            }
                            if width > *current {
                                *current = width;
                            }
                        }
                    }
                }
                Ok(false)
            }),
            preserve_order,
            chunk_size,
        )
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    prepass
        .collect()
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    let width_map = Arc::try_unwrap(width_map)
        .map_err(|_| PyRuntimeError::new_err("failed to finalize width map"))?
        .into_inner()
        .map_err(|_| PyRuntimeError::new_err("width map mutex poisoned"))?;

    let mut columns = Vec::with_capacity(schema_ref.len());
    for (name, dtype) in schema_ref.iter() {
        let width = if matches!(dtype, DataType::String) {
            Some(*width_map.get(name.as_str()).unwrap_or(&1))
        } else {
            None
        };
        columns.push(polars_readstat_rs::StataWriteColumn {
            name: name.as_str().to_string(),
            dtype: dtype.clone(),
            string_width_bytes: width,
        });
    }
    let schema = polars_readstat_rs::StataWriteSchema {
        columns,
        row_count: None,
        value_labels: None,
        variable_labels: None,
        variable_formats: None,
    };

    let (tx, rx) = mpsc::sync_channel::<DataFrame>(2);
    let writer_thread =
        std::thread::spawn(move || writer.write_batches_streaming(rx.into_iter(), schema));

    let sink_plan =
        lf.0.sink_batches(
            PlanCallback::new(move |df: DataFrame| match tx.send(df) {
                Ok(()) => Ok(false),
                Err(_) => Ok(true),
            }),
            preserve_order,
            chunk_size,
        )
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let sink_result = sink_plan.collect();
    let writer_result = writer_thread
        .join()
        .map_err(|_| PyRuntimeError::new_err("Stata writer thread panicked"))?;

    sink_result.map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    writer_result.map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pyfunction]
#[pyo3(signature = (df, path, value_labels=None, variable_labels=None, variable_measure=None, variable_display_width=None, variable_alignment=None, variable_format=None, string_widths=None, missing_ranges=None, merge_informative_nulls=false, informative_null_pairs=None, compressed=None, storage_options=None))]
fn write_spss(
    df: PyDataFrame,
    path: String,
    value_labels: Option<&Bound<PyDict>>,
    variable_labels: Option<&Bound<PyDict>>,
    variable_measure: Option<&Bound<PyDict>>,
    variable_display_width: Option<&Bound<PyDict>>,
    variable_alignment: Option<&Bound<PyDict>>,
    variable_format: Option<&Bound<PyDict>>,
    string_widths: Option<&Bound<PyDict>>,
    missing_ranges: Option<&Bound<PyDict>>,
    merge_informative_nulls: bool,
    informative_null_pairs: Option<HashMap<String, String>>,
    compressed: Option<bool>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["sav", "zsav"])?;
    let compressed = compressed.unwrap_or_else(|| path.to_ascii_lowercase().ends_with(".zsav"));
    let mut writer =
        SpssWriter::with_destination(build_write_target(&path, storage_options)?).with_compression(compressed);
    let value_labels_map = value_labels.map(parse_spss_value_labels).transpose()?;
    if let Some(labels) = value_labels_map.clone() {
        writer = writer.with_value_labels(labels);
    }
    if let Some(labels) = variable_labels {
        writer = writer.with_variable_labels(parse_spss_variable_labels(labels)?);
    }
    if let Some(measure) = variable_measure {
        writer = writer.with_variable_measures(parse_spss_variable_measure(measure)?);
    }
    if let Some(width) = variable_display_width {
        writer = writer.with_variable_display_widths(parse_spss_variable_display_width(width)?);
    }
    if let Some(alignment) = variable_alignment {
        writer = writer.with_variable_alignments(parse_spss_variable_alignment(alignment)?);
    }
    if let Some(format) = variable_format {
        writer = writer.with_variable_formats(parse_spss_variable_format(format)?);
    }
    if let Some(widths) = string_widths {
        writer = writer.with_string_widths(parse_storage_widths_dict(widths)?);
    }
    if let Some(ranges) = missing_ranges {
        writer = writer.with_missing_values(parse_spss_missing_ranges(ranges)?);
    }

    let df_inner = if merge_informative_nulls || informative_null_pairs.is_some() {
        merge_informative_null_columns(
            df.0,
            value_labels_map.as_ref(),
            informative_null_pairs.as_ref(),
        )
        .map_err(|e| PyValueError::new_err(e.to_string()))?
    } else {
        df.0
    };

    writer
        .write_df(&df_inner)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Write SPSS building the writer directly from a metadata DataFrame — no Python dict overhead.
#[pyfunction]
#[pyo3(signature = (df, path, metadata_df, merge_informative_nulls=false, informative_null_pairs=None, compressed=None, storage_options=None))]
fn write_spss_from_df_rs(
    df: PyDataFrame,
    path: String,
    metadata_df: PyDataFrame,
    merge_informative_nulls: bool,
    informative_null_pairs: Option<HashMap<String, String>>,
    compressed: Option<bool>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["sav", "zsav"])?;
    let compressed = compressed.unwrap_or_else(|| path.to_ascii_lowercase().ends_with(".zsav"));
    let mdf_owned = filter_metadata_to_df_columns(&metadata_df.0, &df.0)?;
    let mdf = &mdf_owned;

    let name_ca = mdf.column("name").map_err(|e| PyValueError::new_err(e.to_string()))?.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let measure_ca = mdf.column("measure").map_err(|e| PyValueError::new_err(e.to_string()))?.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let align_ca = mdf.column("alignment").map_err(|e| PyValueError::new_err(e.to_string()))?.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let dw_ca = mdf.column("display_width").map_err(|e| PyValueError::new_err(e.to_string()))?.i32().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let ft_ca = mdf.column("format_type").map_err(|e| PyValueError::new_err(e.to_string()))?.i32().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let fw_ca = mdf.column("format_width").map_err(|e| PyValueError::new_err(e.to_string()))?.i32().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let fd_ca = mdf.column("format_decimals").map_err(|e| PyValueError::new_err(e.to_string()))?.i32().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let sw_col_opt = mdf.column("string_width_bytes").ok().and_then(|c| c.i32().ok().map(|ca| ca.clone()));
    let vl_codes_col = mdf.column("value_label_codes").map_err(|e| PyValueError::new_err(e.to_string()))?.as_materialized_series().clone();
    let vl_labels_col = mdf.column("value_label_labels").map_err(|e| PyValueError::new_err(e.to_string()))?.as_materialized_series().clone();
    let missing_discrete_col = mdf
        .column("missing_discrete")
        .ok()
        .map(|c| c.as_materialized_series().clone());
    let missing_lo_ca = mdf.column("missing_range_lo").ok().and_then(|c| c.f64().ok().cloned());
    let missing_hi_ca = mdf.column("missing_range_hi").ok().and_then(|c| c.f64().ok().cloned());
    let informative_null_indicator_ca = mdf
        .column("informative_null_indicator")
        .ok()
        .and_then(|c| c.str().ok().cloned());

    // Value labels and informative-null pairing are resolved up front (from `mdf` alone,
    // independent of the DataFrame's own column list) because the informative-null merge
    // below needs both — label lookups for cell reconstruction, pairs for which columns to
    // merge — and must run *before* the schema/dtype inference loop, since merging changes
    // struct-shaped columns' dtype (Struct -> numeric) and that dtype decides whether a
    // discrete missing value is written as a number or a string.
    let mut value_labels: SpssValueLabels = HashMap::new();
    let mut informative_null_pairs = informative_null_pairs.unwrap_or_default();
    for i in 0..mdf.height() {
        let Some(name) = name_ca.get(i) else { continue };
        let codes_av = vl_codes_col.get(i).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let lbls_av = vl_labels_col.get(i).map_err(|e| PyValueError::new_err(e.to_string()))?;
        if let (AnyValue::List(codes_s), AnyValue::List(lbls_s)) = (codes_av, lbls_av) {
            let codes_ca = codes_s.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
            let lbls_ca = lbls_s.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
            let mut map: SpssValueLabelMap = HashMap::new();
            for j in 0..codes_s.len() {
                if let (Some(code), Some(lbl)) = (codes_ca.get(j), lbls_ca.get(j)) {
                    if let Ok(v) = code.parse::<f64>() {
                        map.insert(SpssValueLabelKey::from_f64(v), lbl.to_string());
                    }
                }
            }
            if !map.is_empty() {
                value_labels.insert(name.to_string(), map);
            }
        }
        if let Some(ind_ca) = informative_null_indicator_ca.as_ref() {
            if let Some(ind_name) = ind_ca.get(i) {
                informative_null_pairs
                    .entry(name.to_string())
                    .or_insert_with(|| ind_name.to_string());
            }
        }
    }

    let df_inner = if merge_informative_nulls || !informative_null_pairs.is_empty() {
        merge_informative_null_columns(df.0, Some(&value_labels), Some(&informative_null_pairs))
            .map_err(|e| PyValueError::new_err(e.to_string()))?
    } else {
        df.0
    };
    let col_names: HashSet<String> =
        df_inner.get_column_names().iter().map(|s| s.to_string()).collect();

    let (variable_labels, _) = metadata_df_labels_formats(&df_inner, mdf)?;
    let mut variable_measures: SpssVariableMeasures = HashMap::new();
    let mut variable_alignments: SpssVariableAlignments = HashMap::new();
    let mut variable_display_widths: SpssVariableDisplayWidths = HashMap::new();
    let mut variable_formats: SpssVariableFormats = HashMap::new();
    let mut variable_missing: SpssVariableMissingValues = HashMap::new();
    let mut schema_columns: Vec<SpssWriteColumn> = Vec::with_capacity(df_inner.width());

    // Map each metadata row to its column name so we can look rows up while
    // walking the DataFrame's own column list below. Iterating `df_inner`'s columns
    // (rather than `mdf`'s rows) ensures every DataFrame column ends up in
    // schema_columns even when it has no metadata row of its own — otherwise
    // a column absent from e.g. `string_widths`/`variable_labels` would be
    // silently dropped from the written file entirely.
    let mut row_by_name: HashMap<String, usize> = HashMap::with_capacity(mdf.height());
    for i in 0..mdf.height() {
        if let Some(n) = name_ca.get(i) {
            row_by_name.insert(n.to_string(), i);
        }
    }

    for name in df_inner.get_column_names() {
        let name = name.to_string();
        if !col_names.contains(&name) {
            continue;
        }
        let dtype = df_inner.column(&name).map(|s| s.dtype().clone()).unwrap_or(DataType::Null);
        let i = match row_by_name.get(&name) {
            Some(&i) => i,
            None => {
                schema_columns.push(SpssWriteColumn { name, dtype, string_width_bytes: None });
                continue;
            }
        };
        let string_width_bytes = sw_col_opt.as_ref().and_then(|ca| ca.get(i)).map(|w| w as usize);
        let numeric_var = dtype.is_numeric();
        schema_columns.push(SpssWriteColumn { name: name.clone(), dtype, string_width_bytes });
        if let Some(m) = measure_ca.get(i) {
            let spss_measure = match m {
                "nominal" | "Nominal" => Some(SpssMeasure::Nominal),
                "ordinal" | "Ordinal" => Some(SpssMeasure::Ordinal),
                "scale" | "Scale" => Some(SpssMeasure::Scale),
                _ => None,
            };
            if let Some(measure) = spss_measure {
                variable_measures.insert(name.clone(), measure);
            }
        }
        if let Some(a) = align_ca.get(i) {
            let align = match a {
                "left" | "Left" => Some(SpssAlignment::Left),
                "right" | "Right" => Some(SpssAlignment::Right),
                "center" | "Center" => Some(SpssAlignment::Center),
                _ => None,
            };
            if let Some(alignment) = align {
                variable_alignments.insert(name.clone(), alignment);
            }
        }
        if let Some(dw) = dw_ca.get(i) {
            variable_display_widths.insert(name.clone(), dw);
        }
        if let (Some(ft), Some(fw), Some(fd)) = (ft_ca.get(i), fw_ca.get(i), fd_ca.get(i)) {
            variable_formats.insert(name.clone(), SpssVariableFormat {
                format_type: Some(ft as u8),
                width: Some(fw.clamp(1, 255) as u8),
                decimals: Some(fd as u8),
            });
        }

        let mut missing_items: Vec<SpssMissingValue> = Vec::new();
        if let (Some(lo_ca), Some(hi_ca)) = (missing_lo_ca.as_ref(), missing_hi_ca.as_ref()) {
            if let (Some(lo), Some(hi)) = (lo_ca.get(i), hi_ca.get(i)) {
                missing_items.push(SpssMissingValue::Range { lo, hi });
            }
        }
        if let Some(disc_series) = missing_discrete_col.as_ref() {
            let av = disc_series.get(i).map_err(|e| PyValueError::new_err(e.to_string()))?;
            if let AnyValue::List(vals) = av {
                let ca = vals.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
                for j in 0..vals.len() {
                    if let Some(s) = ca.get(j) {
                        if numeric_var {
                            if let Ok(v) = s.parse::<f64>() {
                                missing_items.push(SpssMissingValue::Num(v));
                            }
                        } else {
                            missing_items.push(SpssMissingValue::Str(s.to_string()));
                        }
                    }
                }
            }
        }
        if !missing_items.is_empty() {
            variable_missing.insert(name.clone(), missing_items);
        }
    }

    let mut writer =
        SpssWriter::with_destination(build_write_target(&path, storage_options)?).with_compression(compressed);
    if !schema_columns.is_empty() {
        writer = writer.with_schema(SpssWriteSchema {
            columns: schema_columns,
            row_count: None,
            value_labels: None,
            variable_labels: None,
        });
    }
    if !variable_labels.is_empty() { writer = writer.with_variable_labels(variable_labels); }
    if !variable_measures.is_empty() { writer = writer.with_variable_measures(variable_measures); }
    if !variable_alignments.is_empty() { writer = writer.with_variable_alignments(variable_alignments); }
    if !variable_display_widths.is_empty() { writer = writer.with_variable_display_widths(variable_display_widths); }
    if !variable_formats.is_empty() { writer = writer.with_variable_formats(variable_formats); }
    if !variable_missing.is_empty() { writer = writer.with_missing_values(variable_missing); }
    if !value_labels.is_empty() { writer = writer.with_value_labels(value_labels); }

    writer.write_df(&df_inner).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Write Stata building the writer directly from a metadata DataFrame — no Python dict overhead.
#[pyfunction]
#[pyo3(signature = (df, path, metadata_df, compress, threads, storage_options=None))]
fn write_stata_from_df_rs(
    df: PyDataFrame,
    path: String,
    metadata_df: PyDataFrame,
    compress: Option<bool>,
    threads: Option<usize>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["dta"])?;
    let col_names: HashSet<String> = df.0.get_column_names().iter().map(|s| s.to_string()).collect();
    let mdf_owned = filter_metadata_to_df_columns(&metadata_df.0, &df.0)?;
    let mdf = &mdf_owned;

    let name_ca = mdf.column("name").map_err(|e| PyValueError::new_err(e.to_string()))?.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
    let sw_col_opt = mdf.column("string_width_bytes").ok().and_then(|c| c.i32().ok().map(|ca| ca.clone()));
    let vl_codes_col = mdf.column("value_label_codes").map_err(|e| PyValueError::new_err(e.to_string()))?.as_materialized_series().clone();
    let vl_labels_col = mdf.column("value_label_labels").map_err(|e| PyValueError::new_err(e.to_string()))?.as_materialized_series().clone();

    let (variable_labels, variable_formats) = metadata_df_labels_formats(&df.0, mdf)?;
    let mut value_labels: ValueLabels = HashMap::new();
    let mut schema_columns: Vec<StataWriteColumn> = Vec::with_capacity(df.0.width());

    // Map each metadata row to its column name so we can look rows up while
    // walking the DataFrame's own column list below. Iterating `df`'s columns
    // (rather than `mdf`'s rows) ensures every DataFrame column ends up in
    // schema_columns even when it has no metadata row of its own — otherwise
    // a column absent from e.g. `string_widths`/`variable_labels` would be
    // silently dropped from the written file entirely.
    let mut row_by_name: HashMap<String, usize> = HashMap::with_capacity(mdf.height());
    for i in 0..mdf.height() {
        if let Some(n) = name_ca.get(i) {
            row_by_name.insert(n.to_string(), i);
        }
    }

    for name in df.0.get_column_names() {
        let name = name.to_string();
        if !col_names.contains(&name) {
            continue;
        }
        let dtype = df.0.column(&name).map(|s| s.dtype().clone()).unwrap_or(DataType::Null);
        let i = match row_by_name.get(&name) {
            Some(&i) => i,
            None => {
                schema_columns.push(StataWriteColumn { name, dtype, string_width_bytes: None });
                continue;
            }
        };
        let string_width_bytes = sw_col_opt.as_ref().and_then(|ca| ca.get(i)).map(|w| w as usize);
        schema_columns.push(StataWriteColumn { name: name.clone(), dtype, string_width_bytes });
        let codes_av = vl_codes_col.get(i).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let lbls_av = vl_labels_col.get(i).map_err(|e| PyValueError::new_err(e.to_string()))?;
        if let (AnyValue::List(codes_s), AnyValue::List(lbls_s)) = (codes_av, lbls_av) {
            let codes_ca = codes_s.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
            let lbls_ca = lbls_s.str().map_err(|e| PyValueError::new_err(e.to_string()))?;
            let mut map: BTreeMap<i32, String> = BTreeMap::new();
            for j in 0..codes_s.len() {
                if let (Some(code), Some(lbl)) = (codes_ca.get(j), lbls_ca.get(j)) {
                    if let Ok(v) = code.parse::<i32>() {
                        map.insert(v, lbl.to_string());
                    } else if let Ok(fv) = code.parse::<f64>() {
                        let vi = fv as i32;
                        if (vi as f64) == fv {
                            map.insert(vi, lbl.to_string());
                        }
                    }
                }
            }
            if !map.is_empty() {
                value_labels.insert(name.clone(), map);
            }
        }
    }

    let mut writer = StataWriter::with_destination(build_write_target(&path, storage_options)?);
    if let Some(enable) = compress { writer = writer.with_compress(enable); }
    if let Some(n) = threads { writer = writer.with_n_threads(n); }
    if !schema_columns.is_empty() {
        writer = writer.with_schema(StataWriteSchema {
            columns: schema_columns,
            row_count: None,
            value_labels: None,
            variable_labels: None,
            variable_formats: None,
        });
    }
    if !variable_labels.is_empty() { writer = writer.with_variable_labels(variable_labels); }
    if !variable_formats.is_empty() { writer = writer.with_variable_formats(variable_formats); }
    if !value_labels.is_empty() { writer = writer.with_value_labels(value_labels); }
    writer.write_df(&df.0).map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pyfunction]
#[pyo3(signature = (
    df,
    path,
    version=8,
    table_name=None,
    file_label=None,
    variable_labels=None,
    variable_format=None,
    storage_widths=None,
    storage_options=None,
))]
fn write_xpt(
    df: PyDataFrame,
    path: String,
    version: u8,
    table_name: Option<String>,
    file_label: Option<String>,
    variable_labels: Option<&Bound<PyDict>>,
    variable_format: Option<&Bound<PyDict>>,
    storage_widths: Option<&Bound<PyDict>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["xpt"])?;
    let mut writer =
        XptWriter::with_destination(build_write_target(&path, storage_options)?).with_version(version);
    if let Some(name) = table_name {
        writer = writer.with_table_name(name);
    }
    if let Some(label) = file_label {
        writer = writer.with_file_label(label);
    }
    if let Some(labels) = variable_labels {
        writer = writer.with_variable_labels(parse_variable_labels_dict(labels)?);
    }
    if let Some(formats) = variable_format {
        writer = writer.with_variable_formats(parse_variable_labels_dict(formats)?);
    }
    if let Some(widths) = storage_widths {
        writer = writer.with_storage_widths(parse_storage_widths_dict(widths)?);
    }
    writer
        .write_df(&df.0)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Write XPT building labels/formats directly from a metadata DataFrame.
#[pyfunction]
#[pyo3(signature = (
    df,
    path,
    metadata_df,
    version=8,
    table_name=None,
    file_label=None,
    variable_labels=None,
    variable_format=None,
    storage_widths=None,
    storage_options=None,
))]
fn write_xpt_from_df_rs(
    df: PyDataFrame,
    path: String,
    metadata_df: PyDataFrame,
    version: u8,
    table_name: Option<String>,
    file_label: Option<String>,
    variable_labels: Option<&Bound<PyDict>>,
    variable_format: Option<&Bound<PyDict>>,
    storage_widths: Option<&Bound<PyDict>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["xpt"])?;
    let mdf_owned = filter_metadata_to_df_columns(&metadata_df.0, &df.0)?;
    let mdf = &mdf_owned;
    let (mut labels, mut formats) = metadata_df_labels_formats(&df.0, mdf)?;
    if let Some(explicit_labels) = variable_labels {
        labels.extend(parse_variable_labels_dict(explicit_labels)?);
    }
    if let Some(explicit_formats) = variable_format {
        formats.extend(parse_variable_labels_dict(explicit_formats)?);
    }

    // Build storage_widths from metadata_df's string_width_bytes, then merge explicit overrides.
    let mut metadata_widths: HashMap<String, usize> = HashMap::new();
    if let (Ok(name_col), Ok(sw_col)) = (mdf.column("name"), mdf.column("string_width_bytes")) {
        if let (Ok(name_ca), Ok(sw_ca)) = (name_col.str(), sw_col.i32()) {
            for i in 0..mdf.height() {
                if let (Some(name), Some(w)) = (name_ca.get(i), sw_ca.get(i)) {
                    metadata_widths.insert(name.to_string(), w as usize);
                }
            }
        }
    }
    if let Some(explicit_widths) = storage_widths {
        metadata_widths.extend(parse_storage_widths_dict(explicit_widths)?);
    }

    let mut writer =
        XptWriter::with_destination(build_write_target(&path, storage_options)?).with_version(version);
    if let Some(name) = table_name {
        writer = writer.with_table_name(name);
    }
    if let Some(label) = file_label {
        writer = writer.with_file_label(label);
    }
    if !labels.is_empty() {
        writer = writer.with_variable_labels(labels);
    }
    if !formats.is_empty() {
        writer = writer.with_variable_formats(formats);
    }
    if !metadata_widths.is_empty() {
        writer = writer.with_storage_widths(metadata_widths);
    }
    writer
        .write_df(&df.0)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pyfunction]
#[pyo3(signature = (
    df,
    path,
    dataset_name=None,
    value_labels=None,
    variable_labels=None,
    library=None,
    delete_csv_on_import=false,
    gzip=false
))]
fn write_sas_csv_import(
    df: PyDataFrame,
    path: String,
    dataset_name: Option<String>,
    value_labels: Option<&Bound<PyDict>>,
    variable_labels: Option<&Bound<PyDict>>,
    library: Option<String>,
    delete_csv_on_import: bool,
    gzip: bool,
) -> PyResult<(String, String)> {
    let mut writer = SasWriter::new(path);
    if let Some(name) = dataset_name {
        writer = writer.with_dataset_name(name);
    }
    if let Some(lib) = library {
        writer = writer.with_library(lib);
    }
    if delete_csv_on_import {
        writer = writer.with_delete_csv_on_import(true);
    }
    if gzip {
        writer = writer.with_gzip(true);
    }
    if let Some(labels) = value_labels {
        writer = writer.with_value_labels(parse_sas_value_labels(labels)?);
    }
    if let Some(labels) = variable_labels {
        writer = writer.with_variable_labels(parse_sas_variable_labels(labels)?);
    }
    let (csv_path, sas_path) = writer
        .write_df(&df.0)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok((
        csv_path.to_string_lossy().into_owned(),
        sas_path.to_string_lossy().into_owned(),
    ))
}

#[pyfunction]
#[pyo3(signature = (df, path, file_label=None, variable_labels=None, storage_options=None))]
fn write_por(
    df: PyDataFrame,
    path: String,
    file_label: Option<String>,
    variable_labels: Option<&Bound<PyDict>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["por"])?;
    let mut opts = PorWriteOptions::default();
    opts.file_label = file_label;
    if let Some(labels) = variable_labels {
        opts.variable_labels = Some(parse_variable_labels_dict(labels)?);
    }
    write_por_to_destination(&df.0, build_write_target(&path, storage_options)?, opts)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Write POR building labels directly from a metadata DataFrame.
#[pyfunction]
#[pyo3(signature = (df, path, metadata_df, file_label=None, variable_labels=None, storage_options=None))]
fn write_por_from_df_rs(
    df: PyDataFrame,
    path: String,
    metadata_df: PyDataFrame,
    file_label: Option<String>,
    variable_labels: Option<&Bound<PyDict>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    ensure_extension(&path, &["por"])?;
    let (mut labels, _) = metadata_df_labels_formats(&df.0, &metadata_df.0)?;
    if let Some(explicit_labels) = variable_labels {
        labels.extend(parse_variable_labels_dict(explicit_labels)?);
    }

    let mut opts = PorWriteOptions::default();
    opts.file_label = file_label;
    if !labels.is_empty() {
        opts.variable_labels = Some(labels);
    }
    write_por_to_destination(&df.0, build_write_target(&path, storage_options)?, opts)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pyfunction]
#[pyo3(signature = (path, data=None, storage_options=None))]
fn scan_por_rs(
    path: String,
    data: Option<Vec<u8>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<PyDataFrame> {
    let (source, _) = build_source(&path, data, storage_options)?;
    let (_, df) =
        read_por_from_source(source.as_ref()).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok(PyDataFrame(df))
}

#[pyfunction]
#[pyo3(signature = (path, data=None, storage_options=None))]
fn por_metadata_json_rs(
    path: String,
    data: Option<Vec<u8>>,
    storage_options: Option<HashMap<String, String>>,
) -> PyResult<String> {
    let (source, _) = build_source(&path, data, storage_options)?;
    metadata_json_por_from_source(source.as_ref()).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn parse_stata_value_labels(labels: &Bound<PyDict>) -> PyResult<polars_readstat_rs::ValueLabels> {
    let mut out: polars_readstat_rs::ValueLabels = HashMap::with_capacity(labels.len());
    for (col_obj, map_obj) in labels.iter() {
        let col = col_obj.extract::<String>()?;
        let map = map_obj.cast::<PyDict>()?;
        let mut inner: polars_readstat_rs::ValueLabelMap = BTreeMap::new();
        for (key_obj, val_obj) in map.iter() {
            let key_i64 = key_obj.extract::<i64>()?;
            if key_i64 < i32::MIN as i64 || key_i64 > i32::MAX as i64 {
                return Err(PyValueError::new_err(format!(
                    "Stata value label key out of range for i32: {key_i64}"
                )));
            }
            let value = val_obj.extract::<String>()?;
            inner.insert(key_i64 as i32, value);
        }
        out.insert(col, inner);
    }
    Ok(out)
}

fn parse_stata_variable_labels(
    labels: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::VariableLabels> {
    parse_variable_labels_dict(labels)
}

fn parse_stata_variable_formats(
    formats: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::VariableFormats> {
    let mut out = HashMap::with_capacity(formats.len());
    for (col_obj, format_obj) in formats.iter() {
        let col = col_obj.extract::<String>()?;
        let format = format_obj.extract::<String>()?;
        if format.is_empty() {
            return Err(PyValueError::new_err(format!(
                "Stata variable_format for {col} must not be empty"
            )));
        }
        if !format.starts_with('%') {
            return Err(PyValueError::new_err(format!(
                "Stata variable_format for {col} must start with '%': {format}"
            )));
        }
        out.insert(col, format);
    }
    Ok(out)
}

fn parse_spss_value_labels(
    labels: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SpssValueLabels> {
    let mut out: polars_readstat_rs::SpssValueLabels = HashMap::with_capacity(labels.len());
    for (col_obj, map_obj) in labels.iter() {
        let col = col_obj.extract::<String>()?;
        let map = map_obj.cast::<PyDict>()?;
        let mut inner: polars_readstat_rs::SpssValueLabelMap = HashMap::with_capacity(map.len());
        for (key_obj, val_obj) in map.iter() {
            let key = if let Ok(v) = key_obj.extract::<f64>() {
                polars_readstat_rs::SpssValueLabelKey::from(v)
            } else if let Ok(v) = key_obj.extract::<i64>() {
                polars_readstat_rs::SpssValueLabelKey::from(v as f64)
            } else if let Ok(s) = key_obj.extract::<String>() {
                if let Ok(v) = s.parse::<f64>() {
                    polars_readstat_rs::SpssValueLabelKey::from(v)
                } else {
                    return Err(PyValueError::new_err(format!(
                        "SPSS value label key {s:?} is not numeric"
                    )));
                }
            } else {
                return Err(PyValueError::new_err(
                    "SPSS value label keys must be int, float, or numeric string",
                ));
            };
            let value = val_obj.extract::<String>()?;
            inner.insert(key, value);
        }
        out.insert(col, inner);
    }
    Ok(out)
}

/// Parses `missing_ranges`, matching pyreadstat's `write_sav(missing_ranges=...)` shape:
/// `dict[str, list[int | float | str | dict[str, int | float]]]`. Each list entry is either a
/// discrete value, or a `{"hi": ..., "lo": ...}` dict for a range (numeric only). SPSS's own
/// per-variable limit (max 3 discrete, or max 1 range + 1 discrete) is enforced in the writer,
/// so it applies uniformly whether this dict came from an explicit kwarg or from metadata_df.
fn parse_spss_missing_ranges(
    ranges: &Bound<PyDict>,
) -> PyResult<SpssVariableMissingValues> {
    let mut out: SpssVariableMissingValues = HashMap::with_capacity(ranges.len());
    for (col_obj, items_obj) in ranges.iter() {
        let col = col_obj.extract::<String>()?;
        let items = items_obj.cast::<PyList>().map_err(|_| {
            PyValueError::new_err(format!(
                "missing_ranges[{col:?}] must be a list, got {}",
                items_obj
                    .get_type()
                    .name()
                    .map(|n| n.to_string())
                    .unwrap_or_else(|_| "?".to_string())
            ))
        })?;
        let mut values = Vec::with_capacity(items.len());
        for item in items.iter() {
            if let Ok(dict) = item.cast::<PyDict>() {
                let lo = dict
                    .get_item("lo")?
                    .ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "missing_ranges[{col:?}] range entry is missing 'lo'"
                        ))
                    })?
                    .extract::<f64>()?;
                let hi = dict
                    .get_item("hi")?
                    .ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "missing_ranges[{col:?}] range entry is missing 'hi'"
                        ))
                    })?
                    .extract::<f64>()?;
                values.push(SpssMissingValue::Range { lo, hi });
            } else if let Ok(v) = item.extract::<f64>() {
                values.push(SpssMissingValue::Num(v));
            } else if let Ok(s) = item.extract::<String>() {
                values.push(SpssMissingValue::Str(s));
            } else {
                return Err(PyValueError::new_err(format!(
                    "missing_ranges[{col:?}] entries must be int, float, str, or a \
                     {{'lo':..,'hi':..}} dict"
                )));
            }
        }
        out.insert(col, values);
    }
    Ok(out)
}

fn parse_spss_variable_labels(
    labels: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SpssVariableLabels> {
    parse_variable_labels_dict(labels)
}

fn parse_spss_variable_measure(
    values: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SpssVariableMeasures> {
    let mut out = HashMap::with_capacity(values.len());
    for (col_obj, measure_obj) in values.iter() {
        let col = col_obj.extract::<String>()?;
        let measure = match measure_obj.extract::<String>()?.to_ascii_lowercase().as_str() {
            "unknown" => SpssMeasure::Unknown,
            "nominal" => SpssMeasure::Nominal,
            "ordinal" => SpssMeasure::Ordinal,
            "scale" => SpssMeasure::Scale,
            other => {
                return Err(PyValueError::new_err(format!(
                    "SPSS variable_measure for {col} must be one of unknown, nominal, ordinal, scale; got {other}"
                )))
            }
        };
        out.insert(col, measure);
    }
    Ok(out)
}

fn parse_spss_variable_alignment(
    values: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SpssVariableAlignments> {
    let mut out = HashMap::with_capacity(values.len());
    for (col_obj, alignment_obj) in values.iter() {
        let col = col_obj.extract::<String>()?;
        let alignment = match alignment_obj
            .extract::<String>()?
            .to_ascii_lowercase()
            .as_str()
        {
            "left" => SpssAlignment::Left,
            "right" => SpssAlignment::Right,
            "center" | "centre" => SpssAlignment::Center,
            other => {
                return Err(PyValueError::new_err(format!(
                "SPSS variable_alignment for {col} must be one of left, right, center; got {other}"
            )))
            }
        };
        out.insert(col, alignment);
    }
    Ok(out)
}

fn parse_spss_variable_display_width(
    values: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SpssVariableDisplayWidths> {
    let mut out = HashMap::with_capacity(values.len());
    for (col_obj, width_obj) in values.iter() {
        let col = col_obj.extract::<String>()?;
        let width = width_obj.extract::<i32>()?;
        if width <= 0 {
            return Err(PyValueError::new_err(format!(
                "SPSS variable_display_width for {col} must be > 0"
            )));
        }
        out.insert(col, width);
    }
    Ok(out)
}

fn parse_spss_variable_format(
    values: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SpssVariableFormats> {
    let mut out = HashMap::with_capacity(values.len());
    for (col_obj, format_obj) in values.iter() {
        let col = col_obj.extract::<String>()?;
        let spec = if let Ok(s) = format_obj.extract::<String>() {
            parse_spss_format_string(&col, &s)?
        } else {
            let dict = format_obj.cast::<PyDict>()?;
            let format_type = dict
                .get_item("format_type")?
                .map(|v| v.extract::<u8>())
                .transpose()?;
            let width = dict
                .get_item("width")?
                .map(|v| v.extract::<u8>())
                .transpose()?;
            let decimals = dict
                .get_item("decimals")?
                .or(dict.get_item("decimal_places")?)
                .map(|v| v.extract::<u8>())
                .transpose()?;
            SpssVariableFormat {
                format_type,
                width,
                decimals,
            }
        };
        out.insert(col, spec);
    }
    Ok(out)
}

fn parse_spss_format_string(col: &str, spec: &str) -> PyResult<SpssVariableFormat> {
    let spec = spec.trim();
    if spec.len() < 2 {
        return Err(PyValueError::new_err(format!(
            "SPSS variable_format for {col} is invalid: {spec}"
        )));
    }
    let (kind, rest) = spec.split_at(1);
    let format_type = match kind.to_ascii_uppercase().as_str() {
        "A" => 1,
        "F" => 5,
        other => {
            return Err(PyValueError::new_err(format!(
            "SPSS variable_format for {col} only supports A and F formats currently; got {other}"
        )))
        }
    };
    let (width_str, decimals_str) = rest.split_once('.').unwrap_or((rest, "0"));
    let width_full = width_str.parse::<u32>().map_err(|_| {
        PyValueError::new_err(format!(
            "SPSS variable_format for {col} has invalid width: {spec}"
        ))
    })?;
    let width = width_full.clamp(1, 255) as u8;
    let decimals = decimals_str.parse::<u8>().map_err(|_| {
        PyValueError::new_err(format!(
            "SPSS variable_format for {col} has invalid decimals: {spec}"
        ))
    })?;
    Ok(SpssVariableFormat {
        format_type: Some(format_type),
        width: Some(width),
        decimals: Some(decimals),
    })
}

fn parse_sas_value_labels(labels: &Bound<PyDict>) -> PyResult<polars_readstat_rs::SasValueLabels> {
    let mut out: polars_readstat_rs::SasValueLabels = HashMap::with_capacity(labels.len());
    for (col_obj, map_obj) in labels.iter() {
        let col = col_obj.extract::<String>()?;
        let map = map_obj.cast::<PyDict>()?;
        let mut inner: polars_readstat_rs::SasValueLabelMap = HashMap::with_capacity(map.len());
        for (key_obj, val_obj) in map.iter() {
            let key = if let Ok(v) = key_obj.extract::<i64>() {
                polars_readstat_rs::SasValueLabelKey::from(v as f64)
            } else if let Ok(v) = key_obj.extract::<f64>() {
                polars_readstat_rs::SasValueLabelKey::from(v)
            } else if let Ok(v) = key_obj.extract::<String>() {
                polars_readstat_rs::SasValueLabelKey::from(v.as_str())
            } else {
                return Err(PyValueError::new_err(
                    "SAS value label keys must be int, float, or str",
                ));
            };
            let value = val_obj.extract::<String>()?;
            inner.insert(key, value);
        }
        out.insert(col, inner);
    }
    Ok(out)
}

fn parse_sas_variable_labels(
    labels: &Bound<PyDict>,
) -> PyResult<polars_readstat_rs::SasVariableLabels> {
    parse_variable_labels_dict(labels)
}

fn parse_variable_labels_dict(labels: &Bound<PyDict>) -> PyResult<HashMap<String, String>> {
    let mut out: HashMap<String, String> = HashMap::with_capacity(labels.len());
    for (col_obj, label_obj) in labels.iter() {
        let col = col_obj.extract::<String>()?;
        let label = label_obj.extract::<String>()?;
        out.insert(col, label);
    }
    Ok(out)
}

fn parse_storage_widths_dict(widths: &Bound<PyDict>) -> PyResult<HashMap<String, usize>> {
    let mut out: HashMap<String, usize> = HashMap::with_capacity(widths.len());
    for (col_obj, width_obj) in widths.iter() {
        let col = col_obj.extract::<String>()?;
        let width = width_obj.extract::<usize>()?;
        out.insert(col, width);
    }
    Ok(out)
}

fn filter_metadata_to_df_columns(mdf: &DataFrame, df: &DataFrame) -> PyResult<DataFrame> {
    let col_names: Vec<String> = df.get_column_names().iter().map(|s| s.to_string()).collect();
    let n = col_names.len();
    let keep = DataFrame::new(n, vec![
        Series::new("name".into(), col_names).into(),
    ])
    .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let joined = mdf
        .join(&keep, ["name"], ["name"], JoinArgs::new(JoinType::Inner), None)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    // Inner join may reorder rows; select only original mdf columns to drop any right-side additions
    let orig_cols: Vec<&str> = mdf.get_column_names().iter().map(|s| s.as_str()).collect();
    joined.select(orig_cols).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn metadata_df_labels_formats(
    df: &DataFrame,
    metadata_df: &DataFrame,
) -> PyResult<(HashMap<String, String>, HashMap<String, String>)> {
    let col_names: HashSet<String> = df.get_column_names().iter().map(|s| s.to_string()).collect();
    let name_col = metadata_df
        .column("name")
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let name_ca = name_col
        .str()
        .map_err(|e| PyValueError::new_err(e.to_string()))?;

    let label_col = metadata_df.column("label").ok();
    let label_ca = match label_col.as_ref() {
        Some(col) => Some(col.str().map_err(|e| PyValueError::new_err(e.to_string()))?),
        None => None,
    };
    let format_col = metadata_df.column("format").ok();
    let format_ca = match format_col.as_ref() {
        Some(col) => Some(col.str().map_err(|e| PyValueError::new_err(e.to_string()))?),
        None => None,
    };

    let mut labels = HashMap::new();
    let mut formats = HashMap::new();
    for i in 0..metadata_df.height() {
        let name = match name_ca.get(i) {
            Some(name) if col_names.contains(name) => name,
            _ => continue,
        };
        if let Some(ca) = label_ca {
            if let Some(label) = ca.get(i) {
                labels.insert(name.to_string(), label.to_string());
            }
        }
        if let Some(ca) = format_ca {
            if let Some(format) = ca.get(i) {
                formats.insert(name.to_string(), format.to_string());
            }
        }
    }
    Ok((labels, formats))
}
