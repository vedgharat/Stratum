"""Publish local Spark streaming progress and source-offset lag."""

from __future__ import annotations

import json

from prometheus_client import Gauge, start_http_server
from pyspark.sql.streaming import StreamingQueryListener

ROWS = Gauge("stratum_stream_batch_records", "Input rows in the last data-bearing microbatch", ["query"])
RATE = Gauge("stratum_stream_records_per_second", "Last processed microbatch row rate", ["query"])
SECONDS = Gauge("stratum_stream_batch_seconds", "Last microbatch trigger duration", ["query"])
LAG = Gauge("stratum_stream_kafka_offset_lag", "Kafka source offsets behind latest observed by Spark", ["query"])
LATE = Gauge("stratum_stream_rows_dropped_by_watermark", "Rows dropped by watermark in the last microbatch", ["query"])


class ProgressMetrics(StreamingQueryListener):
    def onQueryStarted(self, event) -> None:
        pass

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        progress = json.loads(event.progress.json)
        name = progress["name"]
        offset_lags = [
            float(source["metrics"]["maxOffsetsBehindLatest"])
            for source in progress["sources"]
            if "maxOffsetsBehindLatest" in source.get("metrics", {})
        ]
        if offset_lags:
            LAG.labels(name).set(max(offset_lags))
        if progress["numInputRows"]:
            ROWS.labels(name).set(progress["numInputRows"])
            RATE.labels(name).set(progress["processedRowsPerSecond"])
            SECONDS.labels(name).set(progress["durationMs"].get("triggerExecution", 0) / 1000)
        LATE.labels(name).set(sum(operator["numRowsDroppedByWatermark"] for operator in progress["stateOperators"]))


def start_metrics(spark, port: int) -> None:
    start_http_server(port)
    spark.streams.addListener(ProgressMetrics())
