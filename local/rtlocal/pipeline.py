"""Local stand-in for a continuous Lakeflow pipeline: Structured Streaming on Delta Lake.

The runner reads the pipelines of databricks.yml and their Lakeflow SQL files. Every streaming
table becomes a micro-batch query with a processing-time trigger, the same shape a continuous
pipeline gives a flow. Expectations become observed counters plus a filter. AUTO CDC becomes a
sequence-gated MERGE that keeps tombstones, because open-source Spark cannot run its own
AUTO CDC on Delta Lake yet. See docs/local-emulation.md for what this does and does not prove.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from . import bundle, paths
from . import lakeflow_sql as L

SEQ, DELETED = "__seq", "__deleted"
STATE_SUFFIX = "__cdc_state"
READY_FILE = paths.STATE / "pipeline.ready"


def build_session(cores: int, memory: str) -> SparkSession:
    return (
        SparkSession.builder.appName("ps-local-pipeline")
        .master(f"local[{cores}]")
        .config("spark.driver.extraClassPath", f"{paths.JARS}/*")
        .config("spark.driver.memory", memory)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(paths.DATA / "pipeline-warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cores))
        # Flows share the cores in turns, so a long merge cannot starve the small appends.
        .config("spark.scheduler.mode", "FAIR")
        # Small local tables: one task rebuilds a table snapshot instead of fifty.
        .config("spark.databricks.delta.snapshotPartitions", "1")
        # Keep file counts in check the way Databricks does for streaming tables.
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "true")
        .getOrCreate()
    )


class EventLog(StreamingQueryListener):
    """One JSON line per micro-batch: the local counterpart of flow_progress events."""

    def __init__(self, path: Path):
        self._path, self._lock = path, threading.Lock()

    def write(self, record: dict) -> None:
        record["logged_at_ms"] = int(time.time() * 1000)
        with self._lock, open(self._path, "a", encoding="utf-8") as out:
            out.write(json.dumps(record, separators=(",", ":")) + "\n")

    def onQueryStarted(self, event):
        self.write({"event": "flow_started", "flow": event.name, "run_id": str(event.runId)})

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        if not progress.get("numInputRows") and not progress.get("observedMetrics"):
            return
        sources = []
        for source in progress.get("sources") or []:
            sources.append(
                {
                    "description": (source.get("description") or "")[:60],
                    "numInputRows": source.get("numInputRows"),
                    "metrics": source.get("metrics") or {},
                }
            )
        self.write(
            {
                "event": "flow_progress",
                "flow": progress.get("name"),
                "batch_id": progress.get("batchId"),
                "batch_started_at": progress.get("timestamp"),
                "num_input_rows": progress.get("numInputRows"),
                "duration_ms": progress.get("durationMs") or {},
                "expectations": progress.get("observedMetrics") or {},
                "sources": sources,
            }
        )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        self.write({"event": "flow_terminated", "run_id": str(event.runId), "exception": event.exception})


class Runner:
    def __init__(self, spark: SparkSession, event_log: EventLog, interval: str):
        self.spark, self.event_log, self.interval = spark, event_log, interval
        self.queries = []
        self.manifest: dict = {"tables": {}, "views": {}}

    @staticmethod
    def table_path(schema: str, name: str) -> str:
        return str(paths.TABLES / schema / name)

    @staticmethod
    def checkpoint(schema: str, name: str) -> str:
        return str(paths.CHECKPOINTS / schema / name)

    def ensure_table(self, path: str, schema) -> None:
        """Create the table empty so downstream streams and readers can start right away."""
        self.spark.createDataFrame([], schema).write.format("delta").mode("ignore").save(path)

    @staticmethod
    def _ordered(pipeline: L.Pipeline) -> list[L.StreamingTable]:
        pending = {name: table for name, table in pipeline.tables.items() if table.query}
        ordered: list[L.StreamingTable] = []
        while pending:
            ready = [
                table
                for table in pending.values()
                if all(dep not in pending for _, dep in L.stream_tables(table.query))
            ]
            if not ready:
                raise ValueError("STREAM() references form a cycle")
            for table in ready:
                ordered.append(pending.pop(table.name))
        return ordered

    def add(self, spec: bundle.PipelineSpec) -> None:
        pipeline = spec.parse()
        targets = {flow.target for flow in pipeline.flows}
        for table in self._ordered(pipeline):
            self._start_table(spec.schema, table)
        for flow in pipeline.flows:
            self._start_flow(spec.schema, flow)
        for name in pipeline.tables:
            if name not in targets:
                self.manifest["tables"][name] = self.table_path(spec.schema, name)

    def _start_table(self, schema: str, table: L.StreamingTable) -> None:
        query = table.query
        for call, options in L.kafka_calls(query):
            view = f"__kafka_{table.name}"
            (
                self.spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", options["bootstrapServers"])
                .option("subscribe", options["subscribe"])
                .option("startingOffsets", options.get("startingOffsets", "latest"))
                .load()
                .createOrReplaceTempView(view)
            )
            query = query.replace(call, view)
        for call, source in L.stream_tables(query):
            view = f"__stream_{table.name}__{source}"
            (
                self.spark.readStream.format("delta")
                .load(self.table_path(schema, source))
                .createOrReplaceTempView(view)
            )
            query = query.replace(call, view)
        frame = self.spark.sql(query)
        path = self.table_path(schema, table.name)
        self.ensure_table(path, frame.schema)
        if table.expectations:
            counters = []
            for expectation in table.expectations:
                # A predicate that evaluates to NULL counts as a violation, as in Lakeflow.
                passed = F.expr(f"coalesce(({expectation.predicate}), false)")
                counters += [
                    F.count(F.when(passed, 1)).alias(f"{expectation.name}.passed_records"),
                    F.count(F.when(~passed, 1)).alias(f"{expectation.name}.failed_records"),
                ]
            frame = frame.observe(table.name, *counters)
            for expectation in table.expectations:
                if expectation.action == "drop":
                    frame = frame.filter(F.expr(f"coalesce(({expectation.predicate}), false)"))
                elif expectation.action == "fail":
                    raise L.UnsupportedStatement("ON VIOLATION FAIL UPDATE is not emulated")
        self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", table.name)
        self.queries.append(
            frame.writeStream.format("delta")
            .outputMode("append")
            .queryName(table.name)
            .option("checkpointLocation", self.checkpoint(schema, table.name))
            .trigger(processingTime=self.interval)
            .start(path)
        )

    def _start_flow(self, schema: str, flow: L.AutoCdcFlow) -> None:
        source = self.spark.readStream.format("delta").load(self.table_path(schema, flow.source))
        columns = list(flow.columns or [c for c in source.columns if c not in (flow.except_columns or ())])
        deleted = F.expr(f"coalesce(({flow.delete_when}), false)") if flow.delete_when else F.lit(False)
        staged_schema = (
            source.withColumn(SEQ, F.expr(flow.sequence_by))
            .withColumn(DELETED, deleted)
            .select(*columns, SEQ, DELETED)
            .schema
        )
        target = self.table_path(schema, flow.target)
        self.ensure_table(target, staged_schema)
        keys = list(flow.keys)
        match = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
        view = f"__cdc_batch_{flow.name}"
        event_log = self.event_log

        def apply_changes(batch, batch_id: int) -> None:
            started = time.time()
            staged = batch.withColumn(SEQ, F.expr(flow.sequence_by)).withColumn(DELETED, deleted).persist()
            try:
                if staged.filter(F.col(SEQ).isNull()).limit(1).count():
                    raise ValueError(f"{flow.name}: NULL sequencing values are not supported")
                # Keep the newest change of each key. On a tie an upsert beats a delete.
                newest = Window.partitionBy(*keys).orderBy(F.col(SEQ).desc(), F.col(DELETED).asc())
                (
                    staged.withColumn("__rn", F.row_number().over(newest))
                    .filter("__rn = 1")
                    .select(*columns, SEQ, DELETED)
                    .createOrReplaceTempView(view)
                )
                # Only a strictly newer change wins, so replays and late events change nothing.
                result = batch.sparkSession.sql(
                    f"MERGE INTO delta.`{target}` t USING {view} s ON {match} "
                    f"WHEN MATCHED AND s.{SEQ} > t.{SEQ} THEN UPDATE SET * "
                    f"WHEN NOT MATCHED THEN INSERT *"
                ).collect()
                metrics = result[0].asDict() if result else {}
                event_log.write(
                    {
                        "event": "auto_cdc_merge",
                        "flow": flow.name,
                        "batch_id": batch_id,
                        "merge_ms": int((time.time() - started) * 1000),
                        "metrics": metrics,
                    }
                )
            finally:
                staged.unpersist()

        self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", flow.name)
        self.queries.append(
            source.writeStream.foreachBatch(apply_changes)
            .queryName(flow.name)
            .option("checkpointLocation", self.checkpoint(schema, flow.name))
            .trigger(processingTime=self.interval)
            .start()
        )
        self.manifest["tables"][flow.target + STATE_SUFFIX] = target
        visible = ", ".join(f"`{column}`" for column in columns)
        self.manifest["views"][flow.target] = (
            f"SELECT {visible} FROM {{schema}}.`{flow.target}{STATE_SUFFIX}` WHERE NOT {DELETED}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bundle", default=str(paths.ROOT / "databricks.yml"))
    parser.add_argument(
        "--pipeline",
        action="append",
        default=[],
        help="Pipeline key from the bundle. Repeat for several. Default: all",
    )
    parser.add_argument(
        "--interval",
        default=os.environ.get("PS_LOCAL_TRIGGER_INTERVAL", "4 seconds"),
        help="Trigger interval of every flow. Lakeflow uses four seconds by default",
    )
    parser.add_argument("--cores", type=int, default=int(os.environ.get("PS_LOCAL_PIPELINE_CORES", "3")))
    parser.add_argument("--memory", default=os.environ.get("PS_LOCAL_PIPELINE_MEMORY", "3g"))
    args = parser.parse_args(argv)

    paths.ensure_dirs()
    specs = bundle.load(Path(args.bundle), paths.LOCAL_BUNDLE_VARIABLES)
    selected = args.pipeline or list(specs)
    unknown = [key for key in selected if key not in specs]
    if unknown:
        parser.error(f"Unknown pipeline {unknown}. The bundle defines {list(specs)}")

    spark = build_session(args.cores, args.memory)
    spark.sparkContext.setLogLevel("WARN")
    event_log = EventLog(paths.EVENT_LOG)
    spark.streams.addListener(event_log)
    runner = Runner(spark, event_log, args.interval)
    for key in selected:
        runner.add(specs[key])
    paths.MANIFEST.write_text(json.dumps(runner.manifest, indent=2), encoding="utf-8")
    flows = [query.name for query in runner.queries]
    READY_FILE.write_text(
        json.dumps({"pid": os.getpid(), "flows": flows, "pipelines": selected, "interval": args.interval}),
        encoding="utf-8",
    )
    event_log.write(
        {"event": "update_started", "pipelines": selected, "flows": flows, "interval": args.interval}
    )
    print(f"READY pipelines={selected} flows={flows}", flush=True)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    failed = None
    while not stop.is_set():
        for query in runner.queries:
            if not query.isActive:
                failed = query
                stop.set()
        stop.wait(1.0)
    READY_FILE.unlink(missing_ok=True)
    for query in runner.queries:
        if query.isActive:
            query.stop()
    if failed is not None:
        error = str(failed.exception())
        event_log.write({"event": "update_failed", "flow": failed.name, "error": error[:2000]})
        print(f"FAILED flow={failed.name}: {error[:2000]}", flush=True)
    else:
        event_log.write({"event": "update_stopped"})
    spark.stop()
    return 1 if failed is not None else 0


if __name__ == "__main__":
    sys.exit(main())
