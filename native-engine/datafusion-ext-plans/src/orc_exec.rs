// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::{
    any::Any,
    fmt,
    fmt::Formatter,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use arrow::{datatypes::SchemaRef, error::ArrowError};
use auron_jni_bridge::{
    conf,
    conf::{BooleanConf, IntConf},
    jni_call_static, jni_new_global_ref, jni_new_string,
};
use bytes::Bytes;
use datafusion::{
    datasource::{
        physical_plan::{FileOpenFuture, FileOpener, FileScanConfig, FileStream},
        schema_adapter::SchemaMapper,
    },
    error::Result,
    execution::context::TaskContext,
    logical_expr::Operator,
    physical_expr::{
        EquivalenceProperties, PhysicalExprRef,
        expressions::{
            BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr, SCAndExpr,
            SCOrExpr,
        },
    },
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream, Statistics,
        execution_plan::{Boundedness, EmissionType},
        metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet},
    },
    scalar::ScalarValue,
};
use datafusion_datasource::PartitionedFile;
use datafusion_ext_commons::{
    arrow::scan_util::splice_partition_columns, df_execution_err, hadoop_fs::FsProvider,
};
use futures::{FutureExt, StreamExt, future::BoxFuture};
use futures_util::TryStreamExt;
use once_cell::sync::OnceCell;
use orc_rust::{
    TimestampPrecision,
    arrow_reader::ArrowReaderBuilder,
    predicate::{Predicate, PredicateValue},
    projection::ProjectionMask,
    read_plan::{ReadMode, ReadObserver, ReadStrategy, StripeReadSummary},
    reader::{AsyncChunkReader, metadata::FileMetadata},
};

use crate::{
    common::execution_context::ExecutionContext,
    scan::{create_auron_schema_mapper, internal_file_reader::InternalFileReader},
};

/// Stripe fallbacks of one task that are logged at error level. A file with many stripes must
/// not flood the log with the same defect.
const MAX_FALLBACK_LOGS_PER_TASK: usize = 20;

/// Execution plan for scanning one or more Orc partitions
#[derive(Debug, Clone)]
pub struct OrcExec {
    fs_resource_id: String,
    base_config: FileScanConfig,
    projected_statistics: Statistics,
    projected_schema: SchemaRef,
    metrics: ExecutionPlanMetricsSet,
    predicate: Option<PhysicalExprRef>,
    props: OnceCell<Arc<PlanProperties>>,
}

impl OrcExec {
    /// Create a new Orc reader execution plan provided file list and
    /// schema.
    pub fn new(
        base_config: FileScanConfig,
        fs_resource_id: String,
        predicate: Option<PhysicalExprRef>,
    ) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();

        let projected_schema = base_config.projected_schema().unwrap_or_else(|_| {
            base_config
                .file_source
                .table_schema()
                .table_schema()
                .clone()
        });
        let projected_statistics = base_config.statistics();

        Self {
            fs_resource_id,
            base_config,
            projected_statistics,
            projected_schema,
            metrics,
            predicate,
            props: OnceCell::new(),
        }
    }
}

impl DisplayAs for OrcExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        let limit = self.base_config.limit;
        let projection = self.base_config.file_source.projection().cloned();
        let file_group = &self.base_config.file_groups;
        let pred = &self.predicate;

        write!(
            f,
            "OrcExec: file_group={file_group:?}, limit={limit:?}, projection={projection:?}, predicate={pred:?}"
        )
    }
}

impl ExecutionPlan for OrcExec {
    fn name(&self) -> &str {
        "OrcExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.props.get_or_init(|| {
            Arc::new(PlanProperties::new(
                EquivalenceProperties::new(self.schema()),
                Partitioning::UnknownPartitioning(self.base_config.file_groups.len()),
                EmissionType::Both,
                Boundedness::Bounded,
            ))
        })
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let exec_ctx = ExecutionContext::new(context, partition, self.schema(), &self.metrics);
        let io_time = exec_ctx.register_timer_metric("io_time");

        // get fs object from jni bridge resource
        let resource_id = jni_new_string!(&self.fs_resource_id)?;
        let fs = jni_call_static!(JniBridge.getResource(resource_id.as_obj()) -> JObject)?;
        let fs_provider = Arc::new(FsProvider::new(jni_new_global_ref!(fs.as_obj())?, &io_time));

        let projection = match self.base_config.file_column_projection_indices() {
            Some(proj) => proj,
            None => (0..self.base_config.file_schema().fields().len()).collect(),
        };
        let num_file_schema_fields = self.base_config.file_schema().fields().len();
        let full_projection = match self.base_config.file_source.projection() {
            Some(proj) => proj.ordered_column_indices(),
            None => (0..num_file_schema_fields + self.base_config.table_partition_cols().len())
                .collect(),
        };

        let force_positional_evolution = conf::ORC_FORCE_POSITIONAL_EVOLUTION.value()?;
        let use_microsecond_precision = conf::ORC_TIMESTAMP_USE_MICROSECOND.value()?;
        let is_case_sensitive = conf::ORC_SCHEMA_CASE_SENSITIVE.value()?;

        let opener: Arc<dyn FileOpener> = Arc::new(OrcOpener {
            projection,
            full_projection,
            output_schema: self.projected_schema.clone(),
            batch_size: conf::ORC_BATCH_SIZE.value()? as usize,
            table_schema: self.base_config.file_schema().clone(),
            fs_provider,
            partition_index: partition,
            metrics: self.metrics.clone(),
            scan_metrics: OrcScanMetrics::new(partition, &self.metrics),
            fallback_logs: Arc::new(AtomicUsize::new(MAX_FALLBACK_LOGS_PER_TASK)),
            force_positional_evolution,
            use_microsecond_precision,
            is_case_sensitive,
            predicate: self.predicate.clone(),
        });

        let file_stream = Box::pin(FileStream::new(
            &self.base_config,
            partition,
            opener,
            exec_ctx.execution_plan_metrics(),
        )?);

        let timed_stream = execute_orc_scan(file_stream, exec_ctx.clone())?;
        Ok(exec_ctx.coalesce_with_default_batch_size(timed_stream))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

fn execute_orc_scan(
    mut stream: Pin<Box<FileStream>>,
    exec_ctx: Arc<ExecutionContext>,
) -> Result<SendableRecordBatchStream> {
    Ok(exec_ctx
        .clone()
        .output_with_sender("OrcScan", move |sender| async move {
            sender.exclude_time(exec_ctx.baseline_metrics().elapsed_compute());
            let _timer = exec_ctx.baseline_metrics().elapsed_compute().timer();
            while let Some(batch) = stream.next().await.transpose()? {
                sender.send(batch).await;
            }
            Ok(())
        }))
}

struct OrcOpener {
    projection: Vec<usize>,
    full_projection: Vec<usize>,
    output_schema: SchemaRef,
    batch_size: usize,
    table_schema: SchemaRef,
    fs_provider: Arc<FsProvider>,
    partition_index: usize,
    metrics: ExecutionPlanMetricsSet,
    /// How the files of the partition were read, counted over all of them
    scan_metrics: OrcScanMetrics,
    /// Stripe fallbacks the task may still log at error level
    fallback_logs: Arc<AtomicUsize>,
    force_positional_evolution: bool,
    use_microsecond_precision: bool,
    is_case_sensitive: bool,
    predicate: Option<PhysicalExprRef>,
}

impl FileOpener for OrcOpener {
    fn open(&self, file_meta: PartitionedFile) -> Result<FileOpenFuture> {
        let path = file_meta.object_meta.location.to_string();
        let stats = Arc::new(OrcFileStats::default());
        let reader = CountingReader {
            reader: JniFileReader(Arc::new(InternalFileReader::try_new(
                self.fs_provider.clone(),
                file_meta.object_meta.clone(),
            )?)),
            metrics: OrcFileMetrics::new(
                self.partition_index,
                file_meta
                    .object_meta
                    .location
                    .filename()
                    .unwrap_or("__default_filename__"),
                &self.metrics,
                self.scan_metrics.clone(),
                stats.clone(),
            ),
        };
        let observer = Arc::new(OrcReadObserver {
            path: path.clone(),
            stats: stats.clone(),
            metrics: self.scan_metrics.clone(),
            fallback_logs: self.fallback_logs.clone(),
        });
        let batch_size = self.batch_size;
        let projection = self.projection.clone();
        let projected_schema = SchemaRef::from(self.table_schema.project(&projection)?);
        let schema_adapter = SchemaAdapter::new(
            self.table_schema.clone(),
            projected_schema.clone(),
            self.force_positional_evolution,
        );
        let use_microsecond = self.use_microsecond_precision;
        let is_case = self.is_case_sensitive;
        let predicate = self.predicate.clone();
        let full_projection = self.full_projection.clone();
        let output_schema = self.output_schema.clone();
        let num_file_schema_fields = self.table_schema.fields().len();

        Ok(Box::pin(async move {
            let mut builder = ArrowReaderBuilder::try_new_async(reader)
                .await
                .or_else(|err| df_execution_err!("create orc reader error: {err}"))?;
            if use_microsecond {
                builder = builder.with_timestamp_precision(TimestampPrecision::Microsecond);
            }
            if let Some(range) = file_meta.range.clone() {
                let range = range.start as usize..range.end as usize;
                builder = builder.with_file_byte_range(range);
            }

            let (schema_mapping, projection) =
                schema_adapter.map_schema(builder.file_metadata(), is_case)?;

            let projection_mask =
                ProjectionMask::roots(builder.file_metadata().root_data_type(), projection);
            let predicate = convert_predicate_to_orc(predicate, &projected_schema);
            let stream =
                orc_reader_builder(builder, projection_mask, batch_size, predicate, observer)
                    .build_async();

            let adapted = stream
                .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))
                .map(move |maybe_batch| {
                    maybe_batch.and_then(|batch| {
                        let batch = schema_mapping.map_batch(batch)?;
                        if file_meta.partition_values.is_empty() {
                            return Ok(batch);
                        }
                        // DataFusion 55 no longer adds partition columns in FileStream.
                        splice_partition_columns(
                            batch,
                            &full_projection,
                            num_file_schema_fields,
                            &file_meta.partition_values,
                            output_schema.clone(),
                        )
                    })
                });

            // One summary line per file at debug level, once the file was read
            let summary = futures::stream::poll_fn(move |_| {
                stats.log_summary(&path);
                std::task::Poll::Ready(None)
            });

            Ok(adapted.chain(summary).boxed())
        }))
    }
}

/// Sets what the reader of an ORC file reads and how it reports it: the columns, the batch
/// size, the predicate the row groups are pruned with, and the observer.
///
/// The streams of a stripe are read as few merged ranges instead of one read per stream, and
/// the data streams of a stripe that the predicate rules out entirely are not read at all. If
/// the reading plan of a stripe turns out to be inconsistent with the stripe, the reader reads
/// that stripe stream by stream and reports it to the observer.
fn orc_reader_builder<R: AsyncChunkReader>(
    mut builder: ArrowReaderBuilder<R>,
    projection_mask: ProjectionMask,
    batch_size: usize,
    predicate: Option<Predicate>,
    observer: Arc<dyn ReadObserver>,
) -> ArrowReaderBuilder<R> {
    builder = builder
        .with_batch_size(batch_size)
        .with_projection(projection_mask)
        .with_read_strategy(ReadStrategy::Coalesced)
        .with_read_observer(observer);
    if let Some(predicate) = predicate {
        builder = builder.with_predicate(predicate);
    }
    builder
}

/// An ORC file opened through the JNI bridge
struct JniFileReader(Arc<InternalFileReader>);

impl AsyncChunkReader for JniFileReader {
    fn len(&mut self) -> BoxFuture<'_, std::io::Result<u64>> {
        async move { Ok(self.0.get_meta().size) }.boxed()
    }

    fn get_bytes(
        &mut self,
        offset_from_start: u64,
        length: u64,
    ) -> BoxFuture<'_, std::io::Result<Bytes>> {
        let range = offset_from_start..(offset_from_start + length);
        async move { self.0.read_fully(range).map_err(|e| e.into()) }.boxed()
    }
}

/// Reads an ORC file through `reader`, counting every read in the metrics of the scan.
struct CountingReader<R> {
    reader: R,
    metrics: OrcFileMetrics,
}

impl<R: AsyncChunkReader> AsyncChunkReader for CountingReader<R> {
    fn len(&mut self) -> BoxFuture<'_, std::io::Result<u64>> {
        self.reader.len()
    }

    fn get_bytes(
        &mut self,
        offset_from_start: u64,
        length: u64,
    ) -> BoxFuture<'_, std::io::Result<Bytes>> {
        self.metrics.record_read(length);
        self.reader.get_bytes(offset_from_start, length)
    }
}

struct SchemaAdapter {
    table_schema: SchemaRef,
    projected_schema: SchemaRef,
    force_positional_evolution: bool,
}

impl SchemaAdapter {
    pub fn new(
        table_schema: SchemaRef,
        projected_schema: SchemaRef,
        force_positional_evolution: bool,
    ) -> Self {
        Self {
            table_schema,
            projected_schema,
            force_positional_evolution,
        }
    }

    fn map_schema(
        &self,
        orc_file_meta: &FileMetadata,
        is_case_sensitive: bool,
    ) -> Result<(Arc<dyn SchemaMapper>, Vec<usize>)> {
        let mut projection = Vec::with_capacity(self.projected_schema.fields().len());
        let mut field_mappings = vec![None; self.projected_schema.fields().len()];

        let file_named_columns = orc_file_meta.root_data_type().children();
        if self.force_positional_evolution
            || file_named_columns
                .iter()
                .all(|named_col| named_col.name().starts_with("_col"))
        {
            let table_schema_fields = self.table_schema.fields();
            assert!(
                file_named_columns.len() <= table_schema_fields.len(),
                "The given table schema {:?} (length:{}) has fewer {} fields than \
                the actual ORC physical schema {:?} (length:{})",
                table_schema_fields,
                table_schema_fields.len(),
                file_named_columns.len() - table_schema_fields.len(),
                file_named_columns,
                file_named_columns.len()
            );
            for (proj_idx, project_field) in self.projected_schema.fields.iter().enumerate() {
                match self.table_schema.fields().find(project_field.name()) {
                    Some((tbl_idx, _)) => {
                        if let Some(named_column) = file_named_columns.get(tbl_idx) {
                            field_mappings[proj_idx] = Some(projection.len());
                            projection.push(named_column.data_type().column_index());
                        }
                    }
                    None => {
                        return df_execution_err!(
                            "Cannot find field {} in table schema {:?}",
                            project_field.name(),
                            table_schema_fields
                        );
                    }
                }
            }
        } else if is_case_sensitive {
            for named_column in file_named_columns {
                if let Some((proj_idx, _)) =
                    self.projected_schema.fields().find(named_column.name())
                {
                    field_mappings[proj_idx] = Some(projection.len());
                    projection.push(named_column.data_type().column_index());
                }
            }
        } else {
            for named_column in file_named_columns {
                // Case-insensitive field name matching
                let named_column_name_lower = named_column.name().to_lowercase();
                if let Some((proj_idx, _)) = self
                    .projected_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .find(|(_, f)| f.name().to_lowercase() == named_column_name_lower)
                {
                    field_mappings[proj_idx] = Some(projection.len());
                    projection.push(named_column.data_type().column_index());
                }
            }
        }

        Ok((
            create_auron_schema_mapper(&self.projected_schema, &field_mappings),
            projection,
        ))
    }
}

/// Counters of how the ORC files of a scan partition were read. They are counted over all the
/// files of the partition and carry no file name label, so that their number does not grow
/// with the files.
#[derive(Clone)]
struct OrcScanMetrics {
    /// Reads issued for the files, the ones of their tails included
    read_requests: Count,
    /// Bytes requested by them
    bytes_read: Count,
    index_bytes_read: Count,
    data_bytes_read: Count,
    stripes_total: Count,
    stripes_skipped: Count,
    row_groups_total: Count,
    row_groups_pruned: Count,
}

fn scan_counter(metrics: &ExecutionPlanMetricsSet, name: &'static str, partition: usize) -> Count {
    MetricBuilder::new(metrics).counter(name, partition)
}

impl OrcScanMetrics {
    fn new(partition: usize, metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            read_requests: scan_counter(metrics, "read_requests", partition),
            bytes_read: scan_counter(metrics, "bytes_read", partition),
            index_bytes_read: scan_counter(metrics, "index_bytes_read", partition),
            data_bytes_read: scan_counter(metrics, "data_bytes_read", partition),
            stripes_total: scan_counter(metrics, "stripes_total", partition),
            stripes_skipped: scan_counter(metrics, "stripes_skipped", partition),
            row_groups_total: scan_counter(metrics, "row_groups_total", partition),
            row_groups_pruned: scan_counter(metrics, "row_groups_pruned", partition),
        }
    }
}

/// How one ORC file was read: by the reader that counts its reads, and by the observer that
/// counts its stripes.
#[derive(Default)]
struct OrcFileStats {
    reads: AtomicU64,
    bytes: AtomicU64,
    index_bytes: AtomicU64,
    data_bytes: AtomicU64,
    data_bytes_skipped: AtomicU64,
    stripes: AtomicU64,
    stripes_skipped: AtomicU64,
    row_groups: AtomicU64,
    row_groups_pruned: AtomicU64,
    /// Reading modes of the stripes of the file, see the `MODE_*` constants
    modes: AtomicUsize,
}

const MODE_LEGACY: usize = 1;
const MODE_COALESCED: usize = 2;
const MODE_INDEX_FIRST: usize = 4;

fn mode_bit(mode: ReadMode) -> usize {
    match mode {
        ReadMode::Legacy => MODE_LEGACY,
        ReadMode::Coalesced => MODE_COALESCED,
        ReadMode::IndexFirst => MODE_INDEX_FIRST,
    }
}

impl OrcFileStats {
    /// Logs one line with how the file was read
    fn log_summary(&self, path: &str) {
        if !log::log_enabled!(log::Level::Debug) {
            return;
        }
        let modes = self.modes.load(Ordering::Relaxed);
        let mode = [
            (MODE_LEGACY, "legacy"),
            (MODE_COALESCED, "coalesced"),
            (MODE_INDEX_FIRST, "index_first"),
        ]
        .into_iter()
        .filter(|(bit, _)| modes & bit != 0)
        .map(|(_, name)| name)
        .collect::<Vec<_>>()
        .join("|");
        let count = |counter: &AtomicU64| counter.load(Ordering::Relaxed);

        log::debug!(
            "AURON_ORC file={path} mode={mode} stripes={} skipped={} row_groups={} pruned={} \
             reads={} bytes={} index={} data={} data_skipped={}",
            count(&self.stripes),
            count(&self.stripes_skipped),
            count(&self.row_groups),
            count(&self.row_groups_pruned),
            count(&self.reads),
            count(&self.bytes),
            count(&self.index_bytes),
            count(&self.data_bytes),
            count(&self.data_bytes_skipped),
        );
    }
}

/// Metrics of one ORC file: the bytes scanned from it, by file name, and its share of the
/// counters of the scan.
#[derive(Clone)]
struct OrcFileMetrics {
    bytes_scanned: Count,
    scan_metrics: OrcScanMetrics,
    stats: Arc<OrcFileStats>,
}

impl OrcFileMetrics {
    fn new(
        partition: usize,
        filename: &str,
        metrics: &ExecutionPlanMetricsSet,
        scan_metrics: OrcScanMetrics,
        stats: Arc<OrcFileStats>,
    ) -> Self {
        let bytes_scanned = MetricBuilder::new(metrics)
            .with_new_label("filename", filename.to_string())
            .counter("bytes_scanned", partition);
        Self {
            bytes_scanned,
            scan_metrics,
            stats,
        }
    }

    /// Counts a read of `length` bytes
    fn record_read(&self, length: u64) {
        self.bytes_scanned.add(length as usize);
        self.scan_metrics.bytes_read.add(length as usize);
        self.scan_metrics.read_requests.add(1);
        self.stats.reads.fetch_add(1, Ordering::Relaxed);
        self.stats.bytes.fetch_add(length, Ordering::Relaxed);
    }
}

/// Counts what the reader of an ORC file reports in the metrics of the scan
struct OrcReadObserver {
    path: String,
    stats: Arc<OrcFileStats>,
    metrics: OrcScanMetrics,
    fallback_logs: Arc<AtomicUsize>,
}

impl ReadObserver for OrcReadObserver {
    fn on_stripe(&self, summary: &StripeReadSummary) {
        let stats = &self.stats;
        let add = |counter: &AtomicU64, value: u64| counter.fetch_add(value, Ordering::Relaxed);

        add(&stats.stripes, 1);
        add(&stats.index_bytes, summary.index_bytes);
        add(&stats.data_bytes, summary.data_bytes);
        add(&stats.data_bytes_skipped, summary.data_bytes_skipped);
        add(&stats.row_groups, summary.row_groups as u64);
        add(&stats.row_groups_pruned, summary.row_groups_pruned as u64);
        stats
            .modes
            .fetch_or(mode_bit(summary.mode), Ordering::Relaxed);

        self.metrics.stripes_total.add(1);
        self.metrics
            .index_bytes_read
            .add(summary.index_bytes as usize);
        self.metrics
            .data_bytes_read
            .add(summary.data_bytes as usize);
        self.metrics.row_groups_total.add(summary.row_groups);
        self.metrics
            .row_groups_pruned
            .add(summary.row_groups_pruned);
        if summary.skipped {
            add(&stats.stripes_skipped, 1);
            self.metrics.stripes_skipped.add(1);
        }
    }

    fn on_fallback(&self, stripe_index: usize, reason: &str) {
        // A defect shows in every stripe of every file: log it for the first few only
        let logged =
            self.fallback_logs
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                });
        if logged.is_ok() {
            log::error!(
                "AURON_ORC {} stripe {stripe_index} was read stream by stream \
                 instead of as planned: {reason}",
                self.path
            );
        }
    }
}

fn convert_predicate_to_orc(
    predicate: Option<PhysicalExprRef>,
    file_schema: &SchemaRef,
) -> Option<Predicate> {
    let predicate = predicate?;
    convert_expr_to_orc(&predicate, file_schema)
}

/// Flatten AND conditions, omitting unsupported conjuncts only outside NOT.
fn collect_and_predicates(
    expr: &PhysicalExprRef,
    schema: &SchemaRef,
    predicates: &mut Vec<Predicate>,
    allow_partial_and: bool,
) -> bool {
    if let Some(sc_and) = expr.downcast_ref::<SCAndExpr>() {
        return collect_and_predicates(&sc_and.left, schema, predicates, allow_partial_and)
            && collect_and_predicates(&sc_and.right, schema, predicates, allow_partial_and);
    }
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && matches!(binary.op(), Operator::And)
    {
        return collect_and_predicates(binary.left(), schema, predicates, allow_partial_and)
            && collect_and_predicates(binary.right(), schema, predicates, allow_partial_and);
    }
    match convert_expr_to_orc_with_partial_and(expr, schema, allow_partial_and) {
        Some(predicate) => {
            predicates.push(predicate);
            true
        }
        None => allow_partial_and,
    }
}

/// Recursively collect all OR sub-conditions and flatten nested OR
/// structures.
///
/// Returns `false` if any disjunct cannot be converted. OR pushdown must be
/// all-or-nothing: a pushed predicate is only used to skip row groups whose
/// statistics prove no row can match, so it must be implied by the true filter
/// (`true_filter => pushed`). Dropping a disjunct narrows the OR into a subset
/// of the true filter, which makes the reader skip row groups that actually
/// contain matching rows. (Dropping AND conjuncts only loosens the predicate,
/// so that stays safe outside negation.)
fn collect_or_predicates(
    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    schema: &SchemaRef,
    predicates: &mut Vec<Predicate>,
    allow_partial_and: bool,
) -> bool {
    // Handle short-circuit OR expression (SCOrExpr)
    if let Some(sc_or) = expr.downcast_ref::<SCOrExpr>() {
        // Recursively collect OR sub-conditions from both sides
        return collect_or_predicates(&sc_or.left, schema, predicates, allow_partial_and)
            && collect_or_predicates(&sc_or.right, schema, predicates, allow_partial_and);
    }

    // Handle BinaryExpr with OR operator
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && matches!(binary.op(), Operator::Or)
    {
        // Recursively collect OR sub-conditions from both sides
        return collect_or_predicates(binary.left(), schema, predicates, allow_partial_and)
            && collect_or_predicates(binary.right(), schema, predicates, allow_partial_and);
    }

    // Not an OR expression, convert the whole expression as a single disjunct
    // (could be AND, comparison, IS NULL, etc.). If it cannot be converted, the
    // entire OR is unpushable.
    match convert_expr_to_orc_with_partial_and(expr, schema, allow_partial_and) {
        Some(pred) => {
            predicates.push(pred);
            true
        }
        None => false,
    }
}

fn convert_expr_to_orc(expr: &PhysicalExprRef, schema: &SchemaRef) -> Option<Predicate> {
    convert_expr_to_orc_with_partial_and(expr, schema, true)
}

fn convert_expr_to_orc_with_partial_and(
    expr: &PhysicalExprRef,
    schema: &SchemaRef,
    allow_partial_and: bool,
) -> Option<Predicate> {
    // Handle top-level short-circuit AND expression (SCAndExpr)
    if let Some(_sc_and) = expr.downcast_ref::<SCAndExpr>() {
        let mut predicates = Vec::new();
        if !collect_and_predicates(expr, schema, &mut predicates, allow_partial_and) {
            return None;
        }

        if predicates.is_empty() {
            return None;
        }

        if predicates.len() == 1 {
            return Some(
                predicates
                    .into_iter()
                    .next()
                    .expect("Expected non-empty predicates"),
            );
        }

        return Some(Predicate::and(predicates));
    }

    // Handle top-level short-circuit OR expression (SCOrExpr)
    if let Some(_sc_or) = expr.downcast_ref::<SCOrExpr>() {
        let mut predicates = Vec::new();
        if !collect_or_predicates(expr, schema, &mut predicates, allow_partial_and) {
            // an OR disjunct could not be converted: pushing a narrowed
            // predicate would skip row groups holding matching rows
            return None;
        }

        if predicates.is_empty() {
            return None;
        }

        if predicates.len() == 1 {
            return Some(
                predicates
                    .into_iter()
                    .next()
                    .expect("Expected non-empty predicates"),
            );
        }

        return Some(Predicate::or(predicates));
    }

    // Handle top-level AND expression (BinaryExpr with AND operator)
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        if matches!(binary.op(), Operator::And) {
            let mut predicates = Vec::new();
            if !collect_and_predicates(expr, schema, &mut predicates, allow_partial_and) {
                return None;
            }

            if predicates.is_empty() {
                return None;
            }

            if predicates.len() == 1 {
                return Some(
                    predicates
                        .into_iter()
                        .next()
                        .expect("Expected non-empty predicates"),
                );
            }

            return Some(Predicate::and(predicates));
        }

        // Handle top-level OR expression (BinaryExpr with OR operator)
        if matches!(binary.op(), Operator::Or) {
            let mut predicates = Vec::new();
            if !collect_or_predicates(expr, schema, &mut predicates, allow_partial_and) {
                // an OR disjunct could not be converted: pushing a narrowed
                // predicate would skip row groups holding matching rows
                return None;
            }

            if predicates.is_empty() {
                return None;
            }

            if predicates.len() == 1 {
                return Some(
                    predicates
                        .into_iter()
                        .next()
                        .expect("Expected non-empty predicates"),
                );
            }

            return Some(Predicate::or(predicates));
        }
    }

    convert_expr_to_orc_internal(expr, schema)
}

/// Internal conversion function for non-AND/OR expressions.
fn convert_expr_to_orc_internal(
    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    schema: &SchemaRef,
) -> Option<Predicate> {
    // Handle Literal expressions (WHERE true, WHERE false, etc.)
    if let Some(lit) = expr.downcast_ref::<Literal>() {
        match lit.value() {
            ScalarValue::Boolean(Some(true)) => {
                // WHERE true - no filtering needed, return None to skip predicate
                return None;
            }
            ScalarValue::Boolean(Some(false)) => {
                // WHERE false - need to filter all data
                // Create an impossible condition using a schema column if available
                // Use: column IS NULL AND column IS NOT NULL (always false)
                if let Some(field) = schema.fields().first() {
                    let col_name = field.name().as_str();
                    return Some(Predicate::and(vec![
                        Predicate::is_null(col_name),
                        Predicate::not(Predicate::is_null(col_name)),
                    ]));
                }
                // Fallback: no columns in schema, can't create a predicate
                // using a synthetic column name to ensure all data is filtered.
                let col_name = "__orc_where_false_constant__";
                return Some(Predicate::and(vec![
                    Predicate::is_null(col_name),
                    Predicate::not(Predicate::is_null(col_name)),
                ]));
            }
            _ => {
                return None;
            }
        }
    }

    // Handle NOT expressions (WHERE NOT condition)
    if let Some(not_expr) = expr.downcast_ref::<NotExpr>() {
        // Weakening p to q is safe for positive pruning, but NOT(q) is stronger
        // than NOT(p). Preserve every conjunct beneath NOT, even inside OR.
        if let Some(inner_pred) =
            convert_expr_to_orc_with_partial_and(not_expr.arg(), schema, false)
        {
            return Some(Predicate::not(inner_pred));
        }
        return None;
    }

    // Handle IS NULL expressions
    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        if let Some(col) = is_null.arg().downcast_ref::<Column>() {
            let col_name = col.name();
            return Some(Predicate::is_null(col_name));
        }
        return None;
    }

    // Handle IS NOT NULL expressions
    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        if let Some(col) = is_not_null.arg().downcast_ref::<Column>() {
            let col_name = col.name();
            return Some(Predicate::not(Predicate::is_null(col_name)));
        }
        return None;
    }

    // Handle IN expressions (WHERE col IN (val1, val2, ...))
    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        if let Some(col) = in_list.expr().downcast_ref::<Column>() {
            let col_name = col.name();

            // Convert IN to multiple OR conditions: col = val1 OR col = val2 OR ...
            let mut predicates = Vec::new();
            for list_expr in in_list.list() {
                // IN is an OR of equalities: dropping an item can lose matches.
                let lit = list_expr.downcast_ref::<Literal>()?;
                let pred_value = convert_scalar_value(lit.value())?;
                predicates.push(Predicate::eq(col_name, pred_value));
            }

            if predicates.is_empty() {
                return None;
            }

            // If negated is true, it represents NOT IN
            if in_list.negated() {
                return Some(Predicate::not(Predicate::or(predicates)));
            } else {
                return Some(Predicate::or(predicates));
            }
        }
        return None;
    }

    // Handle BinaryExpr (comparison operations)
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        let left = binary.left();
        let right = binary.right();
        let op = binary.op();

        // AND/OR are already handled at the outer level, skip here
        if matches!(op, Operator::And | Operator::Or) {
            return None;
        }

        if let Some(col) = left.downcast_ref::<Column>()
            && let Some(lit) = right.downcast_ref::<Literal>()
        {
            let col_name = col.name();
            let value = lit.value();
            return build_comparison_predicate(col_name, op, value);
        }

        if let Some(lit) = left.downcast_ref::<Literal>()
            && let Some(col) = right.downcast_ref::<Column>()
        {
            let col_name = col.name();
            let value = lit.value();
            return build_comparison_predicate_reversed(col_name, op, value);
        }
    }

    None
}

fn build_comparison_predicate(
    col_name: &str,
    op: &Operator,
    value: &ScalarValue,
) -> Option<Predicate> {
    let predicate_value = convert_scalar_value(value)?;

    match op {
        Operator::Eq => Some(Predicate::eq(col_name, predicate_value)),
        Operator::NotEq => Some(Predicate::ne(col_name, predicate_value)),
        Operator::Lt => Some(Predicate::lt(col_name, predicate_value)),
        Operator::LtEq => Some(Predicate::lte(col_name, predicate_value)),
        Operator::Gt => Some(Predicate::gt(col_name, predicate_value)),
        Operator::GtEq => Some(Predicate::gte(col_name, predicate_value)),
        _ => None,
    }
}

fn build_comparison_predicate_reversed(
    col_name: &str,
    op: &Operator,
    value: &ScalarValue,
) -> Option<Predicate> {
    let predicate_value = convert_scalar_value(value)?;

    match op {
        Operator::Eq => Some(Predicate::eq(col_name, predicate_value)),
        Operator::NotEq => Some(Predicate::ne(col_name, predicate_value)),
        Operator::Lt => Some(Predicate::gt(col_name, predicate_value)),
        Operator::LtEq => Some(Predicate::gte(col_name, predicate_value)),
        Operator::Gt => Some(Predicate::lt(col_name, predicate_value)),
        Operator::GtEq => Some(Predicate::lte(col_name, predicate_value)),
        _ => None,
    }
}

fn convert_scalar_value(value: &ScalarValue) -> Option<PredicateValue> {
    match value {
        ScalarValue::Boolean(v) => Some(PredicateValue::Boolean(*v)),
        ScalarValue::Int8(v) => Some(PredicateValue::Int8(*v)),
        ScalarValue::Int16(v) => Some(PredicateValue::Int16(*v)),
        ScalarValue::Int32(v) => Some(PredicateValue::Int32(*v)),
        ScalarValue::Int64(v) => Some(PredicateValue::Int64(*v)),
        ScalarValue::Float32(v) => Some(PredicateValue::Float32(*v)),
        ScalarValue::Float64(v) => Some(PredicateValue::Float64(*v)),
        ScalarValue::Utf8(v) => Some(PredicateValue::Utf8(v.clone())),
        ScalarValue::LargeUtf8(v) => Some(PredicateValue::Utf8(v.clone())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, Int8Array, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::{
        logical_expr::Operator,
        physical_expr::expressions::{
            BinaryExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NotExpr, SCAndExpr, SCOrExpr,
            in_list,
        },
        scalar::ScalarValue,
    };

    use super::*;

    fn filtered_indexed_orc_values(expr: PhysicalExprRef) -> Vec<i32> {
        use arrow::array::{Array, Int32Array};
        use datafusion::common::cast::as_boolean_array;

        // One indexed row group: [NULL, 1, 2, 3], written by Apache ORC 1.9.8.
        let bytes = Bytes::from_static(include_bytes!("../test-data/mixed-null.orc"));
        let mut builder =
            ArrowReaderBuilder::try_new(bytes).expect("indexed ORC fixture should open");
        let schema = builder.schema();
        if let Some(predicate) = convert_predicate_to_orc(Some(expr.clone()), &schema) {
            builder = builder.with_predicate(predicate);
        }
        builder
            .build()
            .flat_map(|batch| {
                let batch = batch.expect("indexed ORC fixture should decode");
                let selected = expr
                    .evaluate(&batch)
                    .expect("test predicate should evaluate")
                    .into_array(batch.num_rows())
                    .expect("predicate result should match the batch length");
                let filtered = arrow::compute::filter_record_batch(
                    &batch,
                    as_boolean_array(&selected).expect("predicate result should be Boolean"),
                )
                .expect("predicate should filter the batch");
                filtered
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("fixture id column should be Int32")
                    .iter()
                    .map(|id| id.expect("test predicate should exclude NULL ids"))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn id_comparison(op: Operator, value: i32) -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            op,
            Arc::new(Literal::new(ScalarValue::Int32(Some(value)))),
        ))
    }

    fn unsupported_id_comparison() -> PhysicalExprRef {
        // (id + 1) = 3 cannot be evaluated from ORC statistics.
        Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::Plus,
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            )),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(3)))),
        ))
    }

    #[test]
    fn indexed_orc_negation_uses_patched_reader_semantics() {
        // These cases are already fixed by the public orc-rust vendor patch.
        let expr = Arc::new(NotExpr::new(id_comparison(Operator::Eq, 1)));
        assert_eq!(filtered_indexed_orc_values(expr), vec![2, 3]);
        let expr = Arc::new(IsNotNullExpr::new(Arc::new(Column::new("id", 0))));
        assert_eq!(filtered_indexed_orc_values(expr), vec![1, 2, 3]);
    }

    fn partial_and(short_circuit: bool) -> PhysicalExprRef {
        let left = id_comparison(Operator::Lt, 4);
        let right = unsupported_id_comparison();
        if short_circuit {
            Arc::new(SCAndExpr::new(left, right))
        } else {
            Arc::new(BinaryExpr::new(left, Operator::And, right))
        }
    }

    #[test]
    fn indexed_orc_not_must_not_drop_an_and_conjunct() {
        for short_circuit in [false, true] {
            // NOT(id < 4 AND id + 1 = 3) matches 1 and 3.
            // Dropping the second conjunct pushes NOT(id < 4), losing the group.
            let expr = Arc::new(NotExpr::new(partial_and(short_circuit)));
            assert!(convert_predicate_to_orc(Some(expr.clone()), &create_test_schema()).is_none());
            assert_eq!(filtered_indexed_orc_values(expr), vec![1, 3]);
        }
    }

    #[test]
    fn indexed_orc_not_preserves_conjuncts_below_or() {
        for short_circuit in [false, true] {
            let left = partial_and(short_circuit);
            let right = id_comparison(Operator::Eq, 99);
            let inner: PhysicalExprRef = if short_circuit {
                Arc::new(SCOrExpr::new(left, right))
            } else {
                Arc::new(BinaryExpr::new(left, Operator::Or, right))
            };
            let expr = Arc::new(NotExpr::new(inner));
            assert_eq!(filtered_indexed_orc_values(expr), vec![1, 3]);
        }
    }

    #[test]
    fn indexed_orc_in_list_keeps_nonliteral_items() {
        for double_negation in [false, true] {
            let column: PhysicalExprRef = Arc::new(Column::new("id", 0));
            let inner = in_list(
                column.clone(),
                vec![Arc::new(Literal::new(ScalarValue::Int32(Some(99)))), column],
                &double_negation,
                &create_test_schema(),
            )
            .expect("test IN expression should be valid");
            let expr = if double_negation {
                Arc::new(NotExpr::new(inner)) as PhysicalExprRef
            } else {
                inner
            };
            assert_eq!(filtered_indexed_orc_values(expr), vec![1, 2, 3]);
        }
    }

    #[test]
    fn indexed_orc_still_pushes_safe_and_siblings_and_exact_not() {
        for short_circuit in [false, true] {
            let left = id_comparison(Operator::Eq, 1);
            let right: PhysicalExprRef = Arc::new(NotExpr::new(partial_and(short_circuit)));
            let expr: PhysicalExprRef = if short_circuit {
                Arc::new(SCAndExpr::new(left, right))
            } else {
                Arc::new(BinaryExpr::new(left, Operator::And, right))
            };
            let pushed = convert_predicate_to_orc(Some(expr.clone()), &create_test_schema());
            assert_eq!(
                pushed,
                Some(Predicate::eq("id", PredicateValue::Int32(Some(1))))
            );
            assert_eq!(filtered_indexed_orc_values(expr), vec![1]);
        }
        let exact_not = Arc::new(NotExpr::new(id_comparison(Operator::Lt, 4)));
        let predicate = convert_predicate_to_orc(Some(exact_not), &create_test_schema())
            .expect("fully supported NOT predicate should be pushed down");
        let bytes = Bytes::from_static(include_bytes!("../test-data/mixed-null.orc"));
        assert_eq!(
            ArrowReaderBuilder::try_new(bytes)
                .expect("indexed ORC fixture should open")
                .with_predicate(predicate)
                .build()
                .count(),
            0
        );
    }

    fn create_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int32, true),
            Field::new("score", DataType::Float64, true),
        ]))
    }

    #[test]
    fn test_literal_true() {
        let schema = create_test_schema();
        let expr = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        // WHERE true should return None (no filtering)
        assert!(result.is_none());
    }

    #[test]
    fn test_literal_false() {
        let schema = create_test_schema();
        let expr = Arc::new(Literal::new(ScalarValue::Boolean(Some(false))));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        // WHERE false should return a predicate that filters all data
        assert!(result.is_some());
    }

    #[test]
    fn test_comparison_eq() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("id", 0));
        let lit = Arc::new(Literal::new(ScalarValue::Int32(Some(42))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert_eq!(
            format!("{predicate:?}"),
            "Comparison { column: \"id\", op: Equal, value: Int32(Some(42)) }"
        );
    }

    #[test]
    fn test_comparison_ne() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("name", 1));
        let lit = Arc::new(Literal::new(ScalarValue::Utf8(Some("test".to_string()))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::NotEq, lit));

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert_eq!(
            format!("{predicate:?}"),
            "Comparison { column: \"name\", op: NotEqual, value: Utf8(Some(\"test\")) }"
        );
    }

    #[test]
    fn test_comparison_lt_gt_lte_gte() {
        let schema = create_test_schema();

        // Test LT
        let col = Arc::new(Column::new("age", 2));
        let lit = Arc::new(Literal::new(ScalarValue::Int32(Some(30))));
        let expr = Arc::new(BinaryExpr::new(col.clone(), Operator::Lt, lit.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test GT
        let expr = Arc::new(BinaryExpr::new(col.clone(), Operator::Gt, lit.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test LtEq
        let expr = Arc::new(BinaryExpr::new(col.clone(), Operator::LtEq, lit.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test GtEq
        let expr = Arc::new(BinaryExpr::new(col, Operator::GtEq, lit));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
    }

    #[test]
    fn test_comparison_reversed() {
        let schema = create_test_schema();

        // Test all reversed comparison operators
        // Format: (operator, expected_debug_string_fragment)

        // Symmetric operators (Eq, NotEq) - order doesn't change semantics
        let lit = Arc::new(Literal::new(ScalarValue::Int32(Some(42))));
        let col = Arc::new(Column::new("id", 0));
        let expr = Arc::new(BinaryExpr::new(lit.clone(), Operator::Eq, col.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        // 42 = id → id = 42

        let expr = Arc::new(BinaryExpr::new(lit.clone(), Operator::NotEq, col.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        // 42 != id → id != 42

        // Asymmetric operators - must be reversed

        // Test: 42 < id → id > 42
        let expr = Arc::new(BinaryExpr::new(lit.clone(), Operator::Lt, col.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be GreaterThan, not LessThan
        assert!(
            debug_str.contains("GreaterThan") || debug_str.contains("Gt"),
            "Expected GreaterThan for reversed Lt, got: {debug_str}"
        );

        // Test: 42 <= id → id >= 42
        let expr = Arc::new(BinaryExpr::new(lit.clone(), Operator::LtEq, col.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        assert!(
            debug_str.contains("GreaterThanOrEqual")
                || debug_str.contains("GreaterThanEquals")
                || debug_str.contains("Gte"),
            "Expected GreaterThanOrEqual for reversed LtEq, got: {debug_str}"
        );

        // Test: 42 > id → id < 42
        let expr = Arc::new(BinaryExpr::new(lit.clone(), Operator::Gt, col.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        assert!(
            debug_str.contains("LessThan") || debug_str.contains("Lt"),
            "Expected LessThan for reversed Gt, got: {debug_str}"
        );

        // Test: 42 >= id → id <= 42
        let expr = Arc::new(BinaryExpr::new(lit, Operator::GtEq, col));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        assert!(
            debug_str.contains("LessThanOrEqual")
                || debug_str.contains("LessThanEquals")
                || debug_str.contains("Lte"),
            "Expected LessThanOrEqual for reversed GtEq, got: {debug_str}"
        );
    }

    #[test]
    fn test_is_null() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("name", 1));
        let expr = Arc::new(IsNullExpr::new(col));

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert_eq!(format!("{predicate:?}"), "IsNull { column: \"name\" }");
    }

    #[test]
    fn test_is_not_null() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("age", 2));
        let expr = Arc::new(IsNotNullExpr::new(col));

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert_eq!(format!("{predicate:?}"), "Not(IsNull { column: \"age\" })");
    }

    #[test]
    fn test_not_expr() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("id", 0));
        let lit = Arc::new(Literal::new(ScalarValue::Int32(Some(42))));
        let eq_expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        let not_expr = Arc::new(NotExpr::new(eq_expr));

        let result = convert_predicate_to_orc(Some(not_expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert!(format!("{predicate:?}").starts_with("Not(Comparison"));
    }

    #[test]
    fn test_in_list() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("id", 0));
        let values = vec![
            Arc::new(Literal::new(ScalarValue::Int32(Some(1))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Int32(Some(3))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ];
        let expr = in_list(col, values, &false, &schema).expect("valid test in list");

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        // IN list should be converted to OR of equality predicates
        assert!(format!("{predicate:?}").starts_with("Or(["));
    }

    #[test]
    fn test_not_in_list() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("name", 1));
        let values = vec![
            Arc::new(Literal::new(ScalarValue::Utf8(Some("foo".to_string()))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Utf8(Some("bar".to_string()))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ];
        let expr = in_list(col, values, &true, &schema).expect("valid test in list");

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        // NOT IN should be converted to NOT(OR(...))
        assert!(format!("{predicate:?}").starts_with("Not(Or(["));
    }

    #[test]
    fn test_and_simple() {
        let schema = create_test_schema();
        // id = 42 AND age > 18
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(42))));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit1));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(18))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Gt, lit2));

        let and_expr = Arc::new(BinaryExpr::new(expr1, Operator::And, expr2));

        let result = convert_predicate_to_orc(Some(and_expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert!(format!("{predicate:?}").starts_with("And(["));
    }

    #[test]
    fn test_and_nested_flattening() {
        let schema = create_test_schema();
        // ((id = 1 AND age = 2) AND name = "foo") should be flattened to And([...])
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit1));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Eq, lit2));

        let and1 = Arc::new(BinaryExpr::new(expr1, Operator::And, expr2));

        let col3 = Arc::new(Column::new("name", 1));
        let lit3 = Arc::new(Literal::new(ScalarValue::Utf8(Some("foo".to_string()))));
        let expr3 = Arc::new(BinaryExpr::new(col3, Operator::Eq, lit3));

        let and2 = Arc::new(BinaryExpr::new(and1, Operator::And, expr3));

        let result = convert_predicate_to_orc(Some(and2), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to And([cond1, cond2, cond3])
        assert!(debug_str.starts_with("And(["));
        // Count the number of conditions (should be 3)
        let condition_count = debug_str.matches("Comparison").count();
        assert_eq!(condition_count, 3);
    }

    #[test]
    fn test_or_simple() {
        let schema = create_test_schema();
        // id = 1 OR id = 2
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1.clone(), Operator::Eq, lit1));

        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit2));

        let or_expr = Arc::new(BinaryExpr::new(expr1, Operator::Or, expr2));

        let result = convert_predicate_to_orc(Some(or_expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        assert!(format!("{predicate:?}").starts_with("Or(["));
    }

    #[test]
    fn test_or_nested_flattening() {
        let schema = create_test_schema();
        // ((id = 1 OR age = 2) OR score = 3.0) should be flattened
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit1));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Eq, lit2));

        let or1 = Arc::new(BinaryExpr::new(expr1, Operator::Or, expr2));

        let col3 = Arc::new(Column::new("score", 3));
        let lit3 = Arc::new(Literal::new(ScalarValue::Float64(Some(3.0))));
        let expr3 = Arc::new(BinaryExpr::new(col3, Operator::Eq, lit3));

        let or2 = Arc::new(BinaryExpr::new(or1, Operator::Or, expr3));

        let result = convert_predicate_to_orc(Some(or2), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to Or([cond1, cond2, cond3])
        assert!(debug_str.starts_with("Or(["));
        let condition_count = debug_str.matches("Comparison").count();
        assert_eq!(condition_count, 3);
    }

    #[test]
    fn test_or_with_unconvertible_disjunct_not_pushed() {
        let schema = create_test_schema();
        // id = 1 OR (id = age)
        // The second disjunct compares two columns and cannot be converted.
        // The whole OR must NOT push down a narrowed predicate, otherwise the
        // reader would skip row groups that only satisfy the dropped disjunct.
        let id = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let conv = Arc::new(BinaryExpr::new(id.clone(), Operator::Eq, lit1));

        let age = Arc::new(Column::new("age", 2));
        let unconv = Arc::new(BinaryExpr::new(id, Operator::Eq, age));

        let or_expr = Arc::new(BinaryExpr::new(conv, Operator::Or, unconv));

        let result = convert_predicate_to_orc(Some(or_expr), &schema);
        assert!(
            result.is_none(),
            "OR with an unconvertible disjunct must not push down, got: {result:?}"
        );
    }

    #[test]
    fn test_or_with_unconvertible_and_branch_not_pushed() {
        let schema = create_test_schema();
        // (id = age AND age = score) OR (id = 2)
        // The first disjunct is an AND of two column-column comparisons, neither
        // of which converts, so the AND yields no predicate. That disjunct must
        // poison the whole OR rather than being silently dropped. This mirrors
        // the production bug where `cast(type)=2 AND cast(gjo)=1` was dropped.
        let id = Arc::new(Column::new("id", 0));
        let age = Arc::new(Column::new("age", 2));
        let id_eq_age = Arc::new(BinaryExpr::new(id.clone(), Operator::Eq, age.clone()));
        let age_eq_score = Arc::new(BinaryExpr::new(
            age,
            Operator::Eq,
            Arc::new(Column::new("score", 3)),
        ));
        let and_branch = Arc::new(BinaryExpr::new(id_eq_age, Operator::And, age_eq_score));

        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let id_eq_2 = Arc::new(BinaryExpr::new(id, Operator::Eq, lit2));

        let or_expr = Arc::new(BinaryExpr::new(and_branch, Operator::Or, id_eq_2));

        let result = convert_predicate_to_orc(Some(or_expr), &schema);
        assert!(
            result.is_none(),
            "OR whose disjunct is a fully-unconvertible AND must not push down, got: {result:?}"
        );
    }

    #[test]
    fn test_and_keeps_convertible_conjunct_when_or_unconvertible() {
        let schema = create_test_schema();
        // name = "x" AND (id = 1 OR id = age)
        // The OR is unconvertible, but it is an AND conjunct. Dropping it only
        // loosens the pushed predicate, so the convertible name = "x" conjunct
        // must still push down.
        let name = Arc::new(Column::new("name", 1));
        let name_lit = Arc::new(Literal::new(ScalarValue::Utf8(Some("x".to_string()))));
        let name_eq = Arc::new(BinaryExpr::new(name, Operator::Eq, name_lit));

        let id = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let id_eq_1 = Arc::new(BinaryExpr::new(id.clone(), Operator::Eq, lit1));
        let age = Arc::new(Column::new("age", 2));
        let id_eq_age = Arc::new(BinaryExpr::new(id, Operator::Eq, age));
        let or_expr = Arc::new(BinaryExpr::new(id_eq_1, Operator::Or, id_eq_age));

        let and_expr = Arc::new(BinaryExpr::new(name_eq, Operator::And, or_expr));

        let result = convert_predicate_to_orc(Some(and_expr), &schema);
        assert!(result.is_some());
        let debug_str = format!("{:?}", result.expect("Expected valid ORC predicate"));
        // Only the name = "x" conjunct survives; the unconvertible OR is dropped.
        assert!(
            debug_str.contains("\"name\"") && debug_str.contains("Equal"),
            "Expected name = \"x\" to push down, got: {debug_str}"
        );
        assert!(
            !debug_str.contains("Or("),
            "Unconvertible OR must not appear in the pushed predicate, got: {debug_str}"
        );
    }

    #[test]
    fn test_sc_or_with_unconvertible_disjunct_not_pushed() {
        let schema = create_test_schema();
        // Short-circuit OR: id = 1 OR (id = age)
        // Same invariant as the BinaryExpr::Or case, but exercising the
        // SCOrExpr path that the fix also updates.
        let id = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let conv = Arc::new(BinaryExpr::new(id.clone(), Operator::Eq, lit1));

        let age = Arc::new(Column::new("age", 2));
        let unconv = Arc::new(BinaryExpr::new(id, Operator::Eq, age));

        let sc_or_expr = Arc::new(SCOrExpr::new(conv, unconv));

        let result = convert_predicate_to_orc(Some(sc_or_expr), &schema);
        assert!(
            result.is_none(),
            "SCOrExpr with an unconvertible disjunct must not push down, got: {result:?}"
        );
    }

    #[test]
    fn test_complex_mixed_predicates() {
        let schema = create_test_schema();
        // (id = 1 OR id = 2) AND name IS NOT NULL
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1.clone(), Operator::Eq, lit1));

        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit2));

        let or_expr = Arc::new(BinaryExpr::new(expr1, Operator::Or, expr2));

        let col2 = Arc::new(Column::new("name", 1));
        let is_not_null = Arc::new(IsNotNullExpr::new(col2));

        let and_expr = Arc::new(BinaryExpr::new(or_expr, Operator::And, is_not_null));

        let result = convert_predicate_to_orc(Some(and_expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should have And at top level
        assert!(debug_str.contains("And"), "Expected And, got: {debug_str}");
        // Should contain OR for the id conditions
        assert!(debug_str.contains("Or"), "Expected Or, got: {debug_str}");
        // Should contain the IS NOT NULL condition
        assert!(
            debug_str.contains("IsNull"),
            "Expected IsNull, got: {debug_str}",
        );
    }

    #[test]
    fn test_deeply_nested_and() {
        let schema = create_test_schema();
        // Build: (((id = 1 AND age = 2) AND name = "foo") AND score = 3.0)
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit1));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Eq, lit2));

        let and1 = Arc::new(BinaryExpr::new(expr1, Operator::And, expr2));

        let col3 = Arc::new(Column::new("name", 1));
        let lit3 = Arc::new(Literal::new(ScalarValue::Utf8(Some("foo".to_string()))));
        let expr3 = Arc::new(BinaryExpr::new(col3, Operator::Eq, lit3));

        let and2 = Arc::new(BinaryExpr::new(and1, Operator::And, expr3));

        let col4 = Arc::new(Column::new("score", 3));
        let lit4 = Arc::new(Literal::new(ScalarValue::Float64(Some(3.0))));
        let expr4 = Arc::new(BinaryExpr::new(col4, Operator::Eq, lit4));

        let and3 = Arc::new(BinaryExpr::new(and2, Operator::And, expr4));

        let result = convert_predicate_to_orc(Some(and3), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to And([cond1, cond2, cond3, cond4])
        assert!(debug_str.starts_with("And(["));
        let condition_count = debug_str.matches("Comparison").count();
        assert_eq!(condition_count, 4);
    }

    #[test]
    fn test_all_scalar_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("col_bool", DataType::Boolean, true),
            Field::new("col_i8", DataType::Int8, true),
            Field::new("col_i16", DataType::Int16, true),
            Field::new("col_i32", DataType::Int32, true),
            Field::new("col_i64", DataType::Int64, true),
            Field::new("col_f32", DataType::Float32, true),
            Field::new("col_f64", DataType::Float64, true),
            Field::new("col_utf8", DataType::Utf8, true),
        ]));

        // Test Boolean
        let col = Arc::new(Column::new("col_bool", 0));
        let lit = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Int8
        let col = Arc::new(Column::new("col_i8", 1));
        let lit = Arc::new(Literal::new(ScalarValue::Int8(Some(42))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Int16
        let col = Arc::new(Column::new("col_i16", 2));
        let lit = Arc::new(Literal::new(ScalarValue::Int16(Some(1000))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Int32
        let col = Arc::new(Column::new("col_i32", 3));
        let lit = Arc::new(Literal::new(ScalarValue::Int32(Some(100000))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Int64
        let col = Arc::new(Column::new("col_i64", 4));
        let lit = Arc::new(Literal::new(ScalarValue::Int64(Some(1000000000))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Float32
        let col = Arc::new(Column::new("col_f32", 5));
        let lit = Arc::new(Literal::new(ScalarValue::Float32(Some(3.14))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Float64
        let col = Arc::new(Column::new("col_f64", 6));
        let lit = Arc::new(Literal::new(ScalarValue::Float64(Some(2.718))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());

        // Test Utf8
        let col = Arc::new(Column::new("col_utf8", 7));
        let lit = Arc::new(Literal::new(ScalarValue::Utf8(Some("test".to_string()))));
        let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, lit));
        assert!(convert_predicate_to_orc(Some(expr), &schema).is_some());
    }

    #[test]
    fn test_null_literal_in_comparison() {
        let schema = create_test_schema();

        // Test: WHERE id = NULL
        // Note: In SQL semantics, "col = NULL" always evaluates to NULL (not true or
        // false) However, we should still handle it gracefully
        let col = Arc::new(Column::new("id", 0));
        let null_lit = Arc::new(Literal::new(ScalarValue::Int32(None)));
        let expr = Arc::new(BinaryExpr::new(col.clone(), Operator::Eq, null_lit.clone()));

        let result = convert_predicate_to_orc(Some(expr), &schema);
        // Should convert to an ORC predicate (even though semantically it won't match
        // anything)
        assert!(result.is_some());

        // Test: WHERE id != NULL
        let expr = Arc::new(BinaryExpr::new(
            col.clone(),
            Operator::NotEq,
            null_lit.clone(),
        ));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test: WHERE id < NULL
        let expr = Arc::new(BinaryExpr::new(col.clone(), Operator::Lt, null_lit.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test: WHERE id > NULL
        let expr = Arc::new(BinaryExpr::new(col.clone(), Operator::Gt, null_lit.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test: WHERE NULL = id (reversed)
        let expr = Arc::new(BinaryExpr::new(null_lit.clone(), Operator::Eq, col.clone()));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test: WHERE NULL < id (reversed)
        let expr = Arc::new(BinaryExpr::new(null_lit, Operator::Lt, col));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
    }

    #[test]
    fn test_null_in_in_list() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("id", 0));

        // Test: WHERE id IN (1, NULL, 3)
        // This should handle NULL gracefully
        let values = vec![
            Arc::new(Literal::new(ScalarValue::Int32(Some(1))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Int32(None)))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Int32(Some(3))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ];
        let expr = in_list(col.clone(), values, &false, &schema).expect("valid test in list");

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be converted to OR of equality predicates
        // NULL values should be included (even though they won't match)
        assert!(debug_str.starts_with("Or(["));
    }

    #[test]
    fn test_null_in_not_in_list() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("name", 1));

        // Test: WHERE name NOT IN ('foo', NULL, 'bar')
        let values = vec![
            Arc::new(Literal::new(ScalarValue::Utf8(Some("foo".to_string()))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Utf8(None)))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Utf8(Some("bar".to_string()))))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ];
        let expr = in_list(col, values, &true, &schema).expect("valid test in list");

        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be NOT(OR(...))
        assert!(debug_str.starts_with("Not(Or(["));
    }

    #[test]
    fn test_all_null_in_list() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("id", 0));

        // Test: WHERE id IN (NULL, NULL, NULL)
        // Edge case: all values are NULL
        let values = vec![
            Arc::new(Literal::new(ScalarValue::Int32(None)))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Int32(None)))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc::new(Literal::new(ScalarValue::Int32(None)))
                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ];
        let expr = in_list(col, values, &false, &schema).expect("valid test in list");

        let result = convert_predicate_to_orc(Some(expr), &schema);
        // Should still produce a predicate (though it won't match anything)
        assert!(result.is_some());
    }

    #[test]
    fn test_null_with_and_predicate() {
        let schema = create_test_schema();

        // Test: WHERE id = NULL AND age > 18
        let col1 = Arc::new(Column::new("id", 0));
        let null_lit = Arc::new(Literal::new(ScalarValue::Int32(None)));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, null_lit));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(18))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Gt, lit2));

        let and_expr = Arc::new(BinaryExpr::new(expr1, Operator::And, expr2));

        let result = convert_predicate_to_orc(Some(and_expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to And([...])
        assert!(debug_str.contains("And"));
    }

    #[test]
    fn test_null_with_or_predicate() {
        let schema = create_test_schema();

        // Test: WHERE id = NULL OR age > 18
        let col1 = Arc::new(Column::new("id", 0));
        let null_lit = Arc::new(Literal::new(ScalarValue::Int32(None)));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, null_lit));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(18))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Gt, lit2));

        let or_expr = Arc::new(BinaryExpr::new(expr1, Operator::Or, expr2));

        let result = convert_predicate_to_orc(Some(or_expr), &schema);
        assert!(result.is_some());
        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to Or([...])
        assert!(debug_str.contains("Or"));
    }

    #[test]
    fn test_various_null_types() {
        let schema = create_test_schema();

        // Test NULL with different data types
        let test_cases = vec![
            ("id", ScalarValue::Int32(None)),
            ("name", ScalarValue::Utf8(None)),
            ("age", ScalarValue::Int32(None)),
            ("score", ScalarValue::Float64(None)),
        ];

        for (col_name, null_value) in test_cases {
            let col = Arc::new(Column::new(
                col_name,
                schema
                    .index_of(col_name)
                    .expect("Column not found in schema"),
            ));
            let null_lit = Arc::new(Literal::new(null_value));
            let expr = Arc::new(BinaryExpr::new(col, Operator::Eq, null_lit));

            let result = convert_predicate_to_orc(Some(expr), &schema);
            assert!(
                result.is_some(),
                "Failed to convert NULL comparison for column: {col_name}"
            );
        }
    }

    #[test]
    fn test_null_literal_edge_cases() {
        let schema = create_test_schema();
        let col = Arc::new(Column::new("id", 0));

        // Test: WHERE id >= NULL
        let null_lit = Arc::new(Literal::new(ScalarValue::Int32(None)));
        let expr = Arc::new(BinaryExpr::new(
            col.clone(),
            Operator::GtEq,
            null_lit.clone(),
        ));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());

        // Test: WHERE id <= NULL
        let expr = Arc::new(BinaryExpr::new(col, Operator::LtEq, null_lit));
        let result = convert_predicate_to_orc(Some(expr), &schema);
        assert!(result.is_some());
    }

    #[test]
    fn test_where_false_with_empty_schema() {
        // Edge case: WHERE false with an empty schema (no columns)
        let empty_schema = Arc::new(Schema::empty());
        let expr = Arc::new(Literal::new(ScalarValue::Boolean(Some(false))));

        let result = convert_predicate_to_orc(Some(expr), &empty_schema);

        // Should still produce a predicate using a synthetic column name
        // to ensure all data is filtered
        assert!(
            result.is_some(),
            "WHERE false should produce a predicate even with empty schema"
        );

        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");

        // Should use the synthetic column name
        assert!(
            debug_str.contains("__orc_where_false_constant__") || debug_str.contains("And"),
            "Expected synthetic column or And predicate, got: {debug_str}"
        );
    }

    #[test]
    fn test_where_true_with_empty_schema() {
        // Edge case: WHERE true with an empty schema
        let empty_schema = Arc::new(Schema::empty());
        let expr = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));

        let result = convert_predicate_to_orc(Some(expr), &empty_schema);

        // WHERE true should always return None (no filtering)
        assert!(
            result.is_none(),
            "WHERE true should not produce any predicate"
        );
    }

    #[test]
    fn test_short_circuit_and_expr() {
        let schema = create_test_schema();

        // Test: SCAndExpr (short-circuit AND)
        // Simulating: WHERE id = 42 AND age > 18
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(42))));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit1));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(18))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Gt, lit2));

        let sc_and_expr = Arc::new(SCAndExpr::new(expr1, expr2));

        let result = convert_predicate_to_orc(Some(sc_and_expr), &schema);
        assert!(result.is_some(), "SCAndExpr should convert to predicate");

        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to And([...])
        assert!(
            debug_str.contains("And"),
            "Expected And predicate, got: {debug_str}",
        );
    }

    #[test]
    fn test_short_circuit_or_expr() {
        let schema = create_test_schema();

        // Test: SCOrExpr (short-circuit OR)
        // Simulating: WHERE id = 1 OR id = 2
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1.clone(), Operator::Eq, lit1));

        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit2));

        let sc_or_expr = Arc::new(SCOrExpr::new(expr1, expr2));

        let result = convert_predicate_to_orc(Some(sc_or_expr), &schema);
        assert!(result.is_some(), "SCOrExpr should convert to predicate");

        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should be flattened to Or([...])
        assert!(
            debug_str.contains("Or"),
            "Expected Or predicate, got: {debug_str}"
        );
    }

    #[test]
    fn test_nested_short_circuit_exprs() {
        let schema = create_test_schema();

        // Test: Nested SCAndExpr and SCOrExpr
        // Simulating: WHERE (id = 1 OR id = 2) AND age > 18
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let expr1 = Arc::new(BinaryExpr::new(col1.clone(), Operator::Eq, lit1));

        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(2))));
        let expr2 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit2));

        let sc_or_expr = Arc::new(SCOrExpr::new(expr1, expr2));

        let col2 = Arc::new(Column::new("age", 2));
        let lit3 = Arc::new(Literal::new(ScalarValue::Int32(Some(18))));
        let expr3 = Arc::new(BinaryExpr::new(col2, Operator::Gt, lit3));

        let sc_and_expr = Arc::new(SCAndExpr::new(sc_or_expr, expr3));

        let result = convert_predicate_to_orc(Some(sc_and_expr), &schema);
        assert!(
            result.is_some(),
            "Nested SCAndExpr/SCOrExpr should convert to predicate"
        );

        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should have And at top level with Or inside
        assert!(
            debug_str.contains("And"),
            "Expected And at top level, got: {debug_str}"
        );
        assert!(
            debug_str.contains("Or"),
            "Expected Or inside And, got: {debug_str}"
        );
    }

    #[test]
    fn test_mixed_binary_and_short_circuit() {
        let schema = create_test_schema();

        // Test: Mix of BinaryExpr (AND) and SCAndExpr
        // Simulating: WHERE id = 42 AND (age > 18 AND status = 'ACTIVE')
        let col1 = Arc::new(Column::new("id", 0));
        let lit1 = Arc::new(Literal::new(ScalarValue::Int32(Some(42))));
        let expr1 = Arc::new(BinaryExpr::new(col1, Operator::Eq, lit1));

        let col2 = Arc::new(Column::new("age", 2));
        let lit2 = Arc::new(Literal::new(ScalarValue::Int32(Some(18))));
        let expr2 = Arc::new(BinaryExpr::new(col2, Operator::Gt, lit2));

        let col3 = Arc::new(Column::new("name", 1));
        let lit3 = Arc::new(Literal::new(ScalarValue::Utf8(Some("ACTIVE".to_string()))));
        let expr3 = Arc::new(BinaryExpr::new(col3, Operator::Eq, lit3));

        let sc_and_inner = Arc::new(SCAndExpr::new(expr2, expr3));
        let binary_and_outer = Arc::new(BinaryExpr::new(expr1, Operator::And, sc_and_inner));

        let result = convert_predicate_to_orc(Some(binary_and_outer), &schema);
        assert!(
            result.is_some(),
            "Mixed BinaryExpr/SCAndExpr should convert to predicate"
        );

        let predicate = result.expect("Expected valid ORC predicate");
        let debug_str = format!("{predicate:?}");
        // Should all be flattened to And([...])
        assert!(
            debug_str.contains("And"),
            "Expected And predicate, got: {debug_str}"
        );
        // Should have 3 conditions flattened
        let condition_count = debug_str.matches("Comparison").count();
        assert_eq!(
            condition_count, 3,
            "Expected 3 comparison conditions, got: {condition_count}"
        );
    }

    /// An ORC file in memory, which records every read made from it
    #[derive(Clone, Default)]
    struct RecordingReader {
        file: Bytes,
        reads: Arc<std::sync::Mutex<Vec<(u64, u64)>>>,
    }

    impl AsyncChunkReader for RecordingReader {
        fn len(&mut self) -> BoxFuture<'_, std::io::Result<u64>> {
            async move { Ok(self.file.len() as u64) }.boxed()
        }

        fn get_bytes(
            &mut self,
            offset_from_start: u64,
            length: u64,
        ) -> BoxFuture<'_, std::io::Result<Bytes>> {
            self.reads
                .lock()
                .expect("reads of the file are recorded")
                .push((offset_from_start, length));
            let bytes = self
                .file
                .slice(offset_from_start as usize..(offset_from_start + length) as usize);
            async move { Ok(bytes) }.boxed()
        }
    }

    /// A file read the way `OrcOpener` reads one, through the reader that counts the reads
    /// and the observer that counts the stripes
    struct ScannedFile {
        batches: Vec<RecordBatch>,
        /// Every read made from the file, in order
        reads: Vec<(u64, u64)>,
        metadata: FileMetadata,
        metrics: ExecutionPlanMetricsSet,
        /// What the observer counted for the file
        stats: Arc<OrcFileStats>,
    }

    impl ScannedFile {
        /// The reading modes of the stripes of the file, see the `MODE_*` constants
        fn modes(&self) -> usize {
            self.stats.modes.load(Ordering::Relaxed)
        }

        fn row_count(&self) -> usize {
            self.batches.iter().map(|batch| batch.num_rows()).sum()
        }

        fn stripe(&self, stripe_index: usize) -> &orc_rust::stripe::StripeMetadata {
            &self.metadata.stripe_metadatas()[stripe_index]
        }

        /// Byte range of the data streams of a stripe
        fn data_range(&self, stripe_index: usize) -> std::ops::Range<u64> {
            let info = self.stripe(stripe_index);
            info.offset() + info.index_length()..info.footer_offset()
        }

        /// The reads made within a stripe
        fn reads_within(&self, range: &std::ops::Range<u64>) -> Vec<(u64, u64)> {
            self.reads
                .iter()
                .copied()
                .filter(|(offset, length)| range.start <= *offset && offset + length <= range.end)
                .collect()
        }

        /// Value of a counter of the scan, counted over its labels
        fn count(&self, name: &str) -> usize {
            self.metrics
                .clone_inner()
                .iter()
                .filter(|metric| metric.value().name() == name)
                .map(|metric| metric.value().as_usize())
                .sum()
        }
    }

    /// Two stripes of 1049 rows and 11 columns, `_col0` to `_col10`, written with row group
    /// indexes and bloom filters. The first stripe holds values around 65000 in `_col2`, the
    /// second one nothing but -10000.
    fn two_stripe_file() -> Bytes {
        Bytes::from_static(include_bytes!("../test-data/over1k_bloom.orc"))
    }

    /// Reads the file as a scan of partition 0 does, with the columns whose ids `projected`
    /// holds (`_col0` is 1) and a predicate on the columns of the file.
    async fn scan(
        file: Bytes,
        projected: &[usize],
        predicate: Option<PhysicalExprRef>,
    ) -> ScannedFile {
        let metrics = ExecutionPlanMetricsSet::new();
        let scan_metrics = OrcScanMetrics::new(0, &metrics);
        let stats = Arc::new(OrcFileStats::default());
        let recording = RecordingReader {
            file,
            ..Default::default()
        };
        let reader = CountingReader {
            reader: recording.clone(),
            metrics: OrcFileMetrics::new(
                0,
                "over1k_bloom.orc",
                &metrics,
                scan_metrics.clone(),
                stats.clone(),
            ),
        };
        let observer = Arc::new(OrcReadObserver {
            path: "over1k_bloom.orc".to_string(),
            stats: stats.clone(),
            metrics: scan_metrics,
            fallback_logs: Arc::new(AtomicUsize::new(MAX_FALLBACK_LOGS_PER_TASK)),
        });

        let builder = ArrowReaderBuilder::try_new_async(reader)
            .await
            .expect("fixture should open");
        let metadata = builder.file_metadata().clone();
        let predicate = convert_predicate_to_orc(predicate, &builder.schema());
        let projection = ProjectionMask::roots(
            builder.file_metadata().root_data_type(),
            projected.iter().copied(),
        );
        let batches = orc_reader_builder(builder, projection, 1024, predicate, observer)
            .build_async()
            .try_collect()
            .await
            .expect("fixture should decode");

        ScannedFile {
            batches,
            reads: recording
                .reads
                .lock()
                .expect("reads of the file are recorded")
                .clone(),
            metadata,
            metrics,
            stats,
        }
    }

    fn col2_comparison(op: Operator, value: i32) -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("_col2", 2)),
            op,
            Arc::new(Literal::new(ScalarValue::Int32(Some(value)))),
        ))
    }

    #[test]
    fn orc_scan_metrics_are_registered_for_the_spark_side() {
        // The names are the ones `NativeHelper.getNativeOrcScanMetrics` registers
        let metrics = ExecutionPlanMetricsSet::new();
        OrcScanMetrics::new(0, &metrics);
        let names: Vec<String> = metrics
            .clone_inner()
            .iter()
            .map(|metric| metric.value().name().to_string())
            .collect();
        for name in [
            "read_requests",
            "bytes_read",
            "index_bytes_read",
            "data_bytes_read",
            "stripes_total",
            "stripes_skipped",
            "row_groups_total",
            "row_groups_pruned",
        ] {
            assert!(names.contains(&name.to_string()), "{names:?}");
        }
        assert!(!names.contains(&"bytes_scanned".to_string()), "{names:?}");
    }

    #[tokio::test]
    async fn orc_scan_without_predicate_reads_merged_ranges_and_no_indexes() {
        let scanned = scan(two_stripe_file(), &(1..=11).collect::<Vec<_>>(), None).await;

        assert_eq!(scanned.row_count(), 2098);
        assert_eq!(scanned.count("stripes_total"), 2);
        assert_eq!(scanned.count("stripes_skipped"), 0);
        assert_eq!(scanned.count("row_groups_total"), 2);
        assert_eq!(scanned.count("row_groups_pruned"), 0);
        // The row group indexes and bloom filters are not read
        assert_eq!(scanned.count("index_bytes_read"), 0);
        assert_eq!(
            scanned.count("data_bytes_read") as u64,
            (0..2)
                .map(|stripe| scanned.stripe(stripe).data_length())
                .sum::<u64>()
        );
        // Each stripe takes a read of its footer and one of its data streams, which are
        // adjacent: the reader of one read per stream took 42 reads for a stripe
        for stripe in 0..2 {
            let info = scanned.stripe(stripe);
            assert_eq!(
                scanned.reads_within(&(info.offset()..info.footer_offset() + info.footer_length())),
                vec![
                    (info.footer_offset(), info.footer_length()),
                    (info.offset() + info.index_length(), info.data_length()),
                ],
                "stripe {stripe}"
            );
        }
        assert_eq!(scanned.modes(), MODE_COALESCED);
        // Every read, those of the file tail included, is counted once
        assert_eq!(scanned.count("read_requests"), scanned.reads.len());
        assert_eq!(
            scanned.count("bytes_read") as u64,
            scanned.reads.iter().map(|(_, length)| length).sum::<u64>()
        );
    }

    #[tokio::test]
    async fn orc_scan_with_predicate_leaves_out_the_stripe_it_rules_out() {
        let scanned = scan(
            two_stripe_file(),
            &(1..=11).collect::<Vec<_>>(),
            Some(col2_comparison(Operator::Gt, 1000)),
        )
        .await;

        // The second stripe has no value over 1000: it is left out after its row group index
        assert_eq!(scanned.row_count(), 1049);
        assert_eq!(scanned.count("stripes_total"), 2);
        assert_eq!(scanned.count("stripes_skipped"), 1);
        assert_eq!(scanned.count("row_groups_pruned"), 1);
        assert_eq!(scanned.modes(), MODE_INDEX_FIRST);
        assert!(scanned.count("index_bytes_read") > 0);
        assert_eq!(
            scanned.count("data_bytes_read") as u64,
            scanned.stripe(0).data_length()
        );
        assert!(scanned.reads_within(&scanned.data_range(1)).is_empty());

        let mut values = scanned.batches.iter().flat_map(|batch| {
            batch
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("_col2 is Int32")
                .iter()
                .map(|value| value.expect("_col2 is never null"))
                .collect::<Vec<_>>()
        });
        assert!(values.all(|value| value > 1000));
    }

    #[tokio::test]
    async fn orc_scan_prunes_by_a_column_that_is_not_projected() {
        // Only `_col0` is read, but `_col2` decides that the first stripe is not needed
        let scanned = scan(
            two_stripe_file(),
            &[1],
            Some(col2_comparison(Operator::Eq, -10000)),
        )
        .await;

        assert_eq!(scanned.row_count(), 1049);
        assert_eq!(scanned.count("stripes_skipped"), 1);
        assert!(scanned.reads_within(&scanned.data_range(0)).is_empty());
        // the reads of the second stripe: its footer, the index of `_col2`, the streams of `_col0`
        assert_eq!(
            scanned
                .reads_within(&(scanned.stripe(1).offset()..u64::MAX))
                .len(),
            3
        );
        assert_eq!(
            scanned.count("data_bytes_read") as u64,
            scanned
                .reads_within(&scanned.data_range(1))
                .iter()
                .map(|(_, length)| length)
                .sum::<u64>()
        );

        let mut values = scanned.batches.iter().flat_map(|batch| {
            assert_eq!(batch.columns().len(), 1);
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("_col0 is Int8")
                .iter()
                .map(|value| value.expect("_col0 is never null"))
                .collect::<Vec<_>>()
        });
        assert!(values.all(|value| value == -100));
    }
}
