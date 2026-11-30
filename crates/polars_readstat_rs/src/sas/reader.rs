use crate::data::{DataReader, DataSubheader};
use crate::error::Result;
use crate::header::{check_header, read_header};
use crate::metadata::read_metadata_from_source;
use crate::page::PageReader;
use crate::source::{InMemorySource, LocalFileSource, ReadSeek, ReadSource};
use crate::types::{Compression, Endian, Format, Header, Metadata};
use polars::prelude::*;
use std::io::{BufReader, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

/// Main reader for SAS7BDAT files
pub struct Sas7bdatReader {
    source: Arc<dyn ReadSource>,
    header: Header,
    metadata: Metadata,
    endian: Endian,
    format: Format,
    initial_data_subheaders: Vec<DataSubheader>,
    /// 0-based index of the first DATA page (page right after all metadata pages).
    /// Used for analytical parallel seek without scanning the file.
    first_data_page: usize,
    /// Number of data rows that live on MIX pages before the first DATA page.
    /// These are returned by the DataReader before any DATA-page rows.
    mix_data_rows: usize,
}

#[derive(Debug, Clone)]
pub struct OpenProfile {
    pub header_ms: f64,
    pub metadata_ms: f64,
}

#[derive(Debug, Clone)]
pub struct ReadProfile {
    pub parse_rows_ms: f64,
    pub parse_values_ms: f64,
    pub add_row_ms: f64,
    pub build_df_ms: f64,
    pub total_ms: f64,
}

impl Sas7bdatReader {
    /// Open a SAS7BDAT file from a local path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_source(Arc::new(LocalFileSource::new(path)))
    }

    /// Open a SAS7BDAT file already held in memory (e.g. downloaded from S3
    /// or otherwise fetched by the caller).
    pub fn open_bytes(bytes: impl Into<Arc<[u8]>>) -> Result<Self> {
        Self::open_source(Arc::new(InMemorySource::new(bytes)))
    }

    /// Open a SAS7BDAT file from any [`ReadSource`], e.g. a caller-supplied
    /// remote-object backend.
    pub fn open_source(source: Arc<dyn ReadSource>) -> Result<Self> {
        let mut file = source.open_reader()?;

        let (endian, format) = check_header(&mut file)?;
        let header = read_header(&mut file, endian, format)?;

        let (metadata, initial_data_subheaders, first_data_page, mix_data_rows) =
            read_metadata_from_source(source.as_ref(), &header, endian, format)?;

        Ok(Self {
            source,
            header,
            metadata,
            endian,
            format,
            initial_data_subheaders,
            first_data_page,
            mix_data_rows,
        })
    }

    pub fn open_with_profile(path: impl AsRef<Path>) -> Result<(Self, OpenProfile)> {
        let source: Arc<dyn ReadSource> = Arc::new(LocalFileSource::new(path));
        let mut file = source.open_reader()?;

        let header_start = Instant::now();
        let (endian, format) = check_header(&mut file)?;
        let header = read_header(&mut file, endian, format)?;
        let header_ms = header_start.elapsed().as_secs_f64() * 1000.0;

        let metadata_start = Instant::now();
        let (metadata, initial_data_subheaders, first_data_page, mix_data_rows) =
            read_metadata_from_source(source.as_ref(), &header, endian, format)?;
        let metadata_ms = metadata_start.elapsed().as_secs_f64() * 1000.0;

        Ok((
            Self {
                source,
                header,
                metadata,
                endian,
                format,
                initial_data_subheaders,
                first_data_page,
                mix_data_rows,
            },
            OpenProfile {
                header_ms,
                metadata_ms,
            },
        ))
    }

    /// The underlying source backing this reader. Used internally to hand
    /// each parallel worker its own independent handle.
    pub(crate) fn source(&self) -> Arc<dyn ReadSource> {
        self.source.clone()
    }

    /// Entry point for reading. Returns a builder to configure the operation.
    pub fn read(&self) -> ReadBuilder<'_> {
        ReadBuilder::new(self)
    }

    /// Set what reading does with a compressed row that cannot be decoded.
    pub fn set_bad_rows(&mut self, policy: crate::types::BadRows) {
        self.metadata.bad_rows = policy;
    }

    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }
    pub fn header(&self) -> &Header {
        &self.header
    }
    pub fn endian(&self) -> Endian {
        self.endian
    }
    pub fn format(&self) -> Format {
        self.format
    }
    pub fn initial_data_subheaders(&self) -> &[DataSubheader] {
        &self.initial_data_subheaders
    }
    pub fn first_data_page(&self) -> usize {
        self.first_data_page
    }
    pub fn mix_data_rows(&self) -> usize {
        self.mix_data_rows
    }

    /// The single internal execution path for all read operations
    fn execute_read(&self, opts: ReadBuilder) -> Result<DataFrame> {
        let col_indices = resolve_column_indices(&self.metadata, opts.columns.as_deref())?;
        let limit = opts
            .limit
            .unwrap_or(self.metadata.row_count.saturating_sub(opts.offset));

        let missing_null = opts.missing_string_as_null;
        let threads = if opts.parallel {
            opts.num_threads
        } else {
            Some(1)
        };
        let mut iter = crate::sas::polars_output::sas_batch_iter_with_reader(
            self,
            self.source(),
            threads,
            missing_null,
            opts.chunk_size,
            col_indices,
            opts.offset,
            Some(limit),
            opts.preserve_order,
            None,
            opts.informative_nulls.clone(),
        )
        .map_err(|e| crate::error::Error::ParseError(e.to_string()))?;

        let mut df: Option<DataFrame> = None;
        while let Some(batch) = iter.next() {
            let batch = batch.map_err(|e| crate::error::Error::ParseError(e.to_string()))?;
            if let Some(acc) = df.as_mut() {
                acc.vstack_mut(&batch)?;
            } else {
                df = Some(batch);
            }
        }
        let mut df = df.unwrap_or_else(DataFrame::empty);

        if let Some(schema) = opts.schema {
            df = cast_dataframe(df, &schema)?;
        }

        Ok(df)
    }

    /// Profiled read path (streaming execution)
    fn execute_read_profiled(&self, opts: ReadBuilder) -> Result<(DataFrame, ReadProfile)> {
        let total_start = Instant::now();
        let df = self.execute_read(opts)?;
        let total_ms = total_start.elapsed().as_secs_f64() * 1000.0;
        Ok((
            df,
            ReadProfile {
                parse_rows_ms: 0.0,
                parse_values_ms: 0.0,
                add_row_ms: 0.0,
                build_df_ms: total_ms,
                total_ms,
            },
        ))
    }
}

/// Fluent Builder for configuring read operations
pub struct ReadBuilder<'a> {
    reader: &'a Sas7bdatReader,
    columns: Option<Vec<String>>,
    schema: Option<Arc<Schema>>,
    offset: usize,
    limit: Option<usize>,
    parallel: bool,
    num_threads: Option<usize>,
    chunk_size: Option<usize>,
    missing_string_as_null: bool,
    informative_nulls: Option<crate::InformativeNullOpts>,
    preserve_order: bool,
}

impl<'a> ReadBuilder<'a> {
    fn new(reader: &'a Sas7bdatReader) -> Self {
        Self {
            reader,
            columns: None,
            schema: None,
            offset: 0,
            limit: None,
            parallel: true,
            num_threads: None,
            chunk_size: None,
            missing_string_as_null: true,
            informative_nulls: None,
            // Matches `ScanOptions`/the Python bindings' default: parallel workers emit
            // batches as they finish rather than waiting on file order, which avoids
            // stalling on the slowest worker. Opt into `.preserve_order(true)` if row
            // order must match the file (e.g. round-tripping row-for-row).
            preserve_order: false,
        }
    }

    pub fn with_columns(mut self, cols: Vec<String>) -> Self {
        self.columns = Some(cols);
        self
    }
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
    pub fn with_offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }
    pub fn with_schema(mut self, schema: Arc<Schema>) -> Self {
        self.schema = Some(schema);
        self
    }
    pub fn with_n_threads(mut self, n: usize) -> Self {
        self.num_threads = Some(n);
        self
    }
    pub fn with_chunk_size(mut self, n: usize) -> Self {
        self.chunk_size = Some(n);
        self
    }
    pub fn sequential(mut self) -> Self {
        self.parallel = false;
        self
    }
    pub fn missing_string_as_null(mut self, v: bool) -> Self {
        self.missing_string_as_null = v;
        self
    }
    pub fn informative_nulls(mut self, v: Option<crate::InformativeNullOpts>) -> Self {
        self.informative_nulls = v;
        self
    }
    pub fn preserve_order(mut self, v: bool) -> Self {
        self.preserve_order = v;
        self
    }

    pub fn finish(self) -> Result<DataFrame> {
        self.reader.execute_read(self)
    }

    pub fn finish_profiled(self) -> Result<(DataFrame, ReadProfile)> {
        self.reader.execute_read_profiled(self)
    }
}

/// Create a DataReader seeked to `page_number` and limited to `page_count` data-bearing pages.
/// The reader does NOT call skip_rows — it relies purely on the page budget for stopping.
/// `row_start` initialises the current_row counter (for row-index tracking only; does not
/// affect when reading stops).
pub(crate) fn data_reader_at_page_range(
    source: &dyn ReadSource,
    header: &Header,
    metadata: &Metadata,
    endian: Endian,
    format: Format,
    page_number: usize,
    page_count: usize,
    row_start: usize,
) -> Result<DataReader<BufReader<Box<dyn ReadSeek>>>> {
    let byte_offset = header.header_length as u64 + page_number as u64 * header.page_length as u64;
    let byte_end = byte_offset + page_count as u64 * header.page_length as u64;
    let mut file = BufReader::new(source.open_range_reader(byte_offset..byte_end)?);
    file.seek(SeekFrom::Start(byte_offset))?;
    let page_reader = PageReader::new(file, header.clone(), endian, format);
    let mut data_reader =
        DataReader::new(page_reader, metadata.clone(), endian, format, Vec::new())?;
    // DataReader::new() consumes at least one physical page, but may consume more if the
    // first page(s) of this worker's range are non-data-bearing (e.g. AMD pages, pure-metadata
    // META pages).  Using the actual count prevents the worker from reading into the next
    // worker's range when construction skipped over one or more non-data pages.
    let consumed = data_reader.physical_pages_consumed();
    if consumed > page_count {
        // Construction skipped non-data pages past the end of this range before the
        // budget was set; the page it stopped on belongs to the next range.
        data_reader.discard_current_page();
    }
    data_reader.set_max_physical_pages(page_count.saturating_sub(consumed));
    if metadata.compression == Compression::None {
        // The physical budget alone keeps the reader inside its range (a non-data page in
        // the range would otherwise let the data-page budget run into the next range).
        // The data-page budget is what lifts the `row_count` guard for uncompressed reads.
        data_reader.set_max_pages(page_count.saturating_sub(1));
    }
    data_reader.set_current_row(row_start);
    Ok(data_reader)
}

fn resolve_column_indices(
    metadata: &Metadata,
    columns: Option<&[String]>,
) -> Result<Option<Vec<usize>>> {
    columns
        .map(|names| {
            // Duplicate column names shouldn't occur in a well-formed SAS file, but if they
            // did, `.position()`'s original behavior of matching the first occurrence is
            // preserved here via `entry(..).or_insert(..)`.
            let mut index_by_name: std::collections::HashMap<&str, usize> =
                std::collections::HashMap::with_capacity(metadata.columns.len());
            for (idx, c) in metadata.columns.iter().enumerate() {
                index_by_name.entry(c.name.as_str()).or_insert(idx);
            }
            names
                .iter()
                .map(|name| {
                    index_by_name.get(name.as_str()).copied().ok_or_else(|| {
                        crate::error::Error::ParseError(format!("Column '{}' not found", name))
                    })
                })
                .collect()
        })
        .transpose()
}

fn cast_dataframe(mut df: DataFrame, schema: &Schema) -> Result<DataFrame> {
    for (name, dtype) in schema.iter() {
        if let Ok(col) = df.column(name) {
            let casted = col.as_materialized_series().cast(dtype).map_err(|e| {
                crate::error::Error::ParseError(format!("Cast failed for {}: {}", name, e))
            })?;
            df.replace(name, casted.into())?;
        }
    }
    Ok(df)
}
