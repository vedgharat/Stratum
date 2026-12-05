# Reproduce measurements

The [ARM64 report](arm64-100k.md) records the 100,000-row worker comparison and the tuned 1,000,000-row run. The [AMD64 release run](https://github.com/vedgharat/Stratum/actions/runs/47368926948) records the two-million-row load and replay. Both reports include reconciliation.

Use a fresh Compose project for the first batch at each scale. Start one worker with `make up-core`, and run the benchmark with the installed host Python.

```sh
.venv/bin/python -m benchmarks.run --rows 100000
```

Repeat with `--rows 1000000`, `2000000`, or `10000000` when disk and memory permit. Compare with `make up-core SPARK_WORKERS=2` using a fresh catalog at the same scale and the same Spark memory and shuffle settings. Add `--compare-refresh` to time a full Silver reprocessing batch on the same input after the incremental replay. Both batches reconcile against the first published Gold result. The generator streams Parquet in bounded chunks into a timestamped directory under `data/raw/synthetic/benchmarks`. Pass `--raw-dir` to place the generated fixture in another directory within the project.

On the measured 5.8 GiB Docker VM, the million-row run used `TRINO_CONTAINER_MEMORY=2560M make up-core SPARK_WORKERS=1` with the default two-way task concurrency and four-driver cap. Use `docker stats --no-stream` during the run to sample CPU and memory usage.

The default release workflow verifies two million trips. The ten-million-trip run used a four-vCPU AMD64 runner, one 4 GiB Spark executor, 128 shuffle partitions, and `ICEBERG_ADVISORY_PARTITION_SIZE_BYTES=67108864`. This Compose setting passes a 64 MiB Iceberg write shuffle target to Spark. The previous run with the same heap and Iceberg's default target exhausted heap during the staged Gold fact-table write. [Passing run](https://github.com/vedgharat/Stratum/actions/runs/47388699295) · [Earlier trial](https://github.com/vedgharat/Stratum/actions/runs/47373473912/job/145182287641)

The script records Docker architecture, CPU count, memory, Spark worker allocations, fixture size, batch and replay duration, Gold rows and key checksum, physical file size, and individual Trino request durations. Batch time includes driver startup and quality checks. Query latency includes the client and network. Compare results only with the input and environment attached. Replays verify logical table equality.

For a compaction measurement, run `make demo-iceberg` and record the before/after file counts from the same run. A worker restart scenario is available with `STRATUM_RUN_FAULT_TESTS=1 make test-fault` on a disposable project. Record its duration separately from normally running throughput. Streaming progress measurements are exposed by the Spark driver and scraped by the monitoring profile.
