# LineIndexer

LineIndexer is a Hadoop MapReduce project that implements functionality similar to Spark's **`zipWithIndex()`** for large text files stored in HDFS. It assigns a **zero-based global line number** to every line across single or multiple files and splits.

## How It Works

The pipeline runs two MapReduce jobs with a driver-side prefix-sum step in between:

1. **Job 1 (`LineCountJob` / `SplitLineCountMapper`)** — Map-only job that counts lines per `FileSplit` and emits `<fileName_splitStart, lineCount>`.
2. **Offset Builder (`OffsetFileBuilder`)** — Reads all `part-*` files from Job 1, sorts splits by `(fileName, numeric splitStart)`, computes prefix sums, and writes `<fileName_splitStart, globalStartIndex>` to `split_offsets.txt`.
3. **Job 2 (`LineIndexJob` / `LineIndexingMapper` / optional `IndexReducer`)** — Loads `split_offsets.txt` from the distributed cache (supporting both localized cluster symlinks and Hadoop `FileSystem` URIs), computes `globalIndex = splitOffset + localIndex`, and emits `<globalIndex, line>`.
   - `sortedOutput=true` (default): uses 1 reducer (`IndexReducer`) for globally ordered output.
   - `sortedOutput=false`: map-only (`0` reducers) for maximum throughput when global ordering is not needed.

## Project Structure

```text
LineIndexer/
├── pom.xml
├── src/com/lineindexer/
│   ├── LineIndexerDriver.java
│   ├── job1/
│   │   ├── LineCountJob.java
│   │   └── SplitLineCountMapper.java
│   ├── job2/
│   │   ├── IndexReducer.java
│   │   ├── LineIndexJob.java
│   │   └── LineIndexingMapper.java
│   └── util/
│       └── OffsetFileBuilder.java
└── test/com/lineindexer/
    └── LineIndexerTest.java
```

## Build & Test

From the repository root:

```bash
mvn -pl LineIndexer test
mvn -pl LineIndexer package
```

## Usage

```bash
hadoop jar LineIndexer/target/line-indexer-1.0.0-SNAPSHOT.jar \
  com.lineindexer.LineIndexerDriver \
  <inputPath> <tempDir> <finalOutputDir> [sortedOutput=true|false]
```

| Argument | Description |
|----------|-------------|
| `inputPath` | HDFS path of input file or directory of text files |
| `tempDir` | Temporary working directory for Job 1 output and `split_offsets.txt` |
| `finalOutputDir` | Output directory for indexed lines |
| `sortedOutput` | Optional (`true` by default). Set to `false` to skip the sorting reducer |

## Notes

- Works with splittable text formats, arbitrary filenames (including filenames with underscores), and multi-file directories.
- Non-splittable formats (e.g., gzip) are processed as a single split per file.
- Sorting uses a single reducer, which can become a bottleneck on very large outputs; pass `false` for `sortedOutput` to stay map-only.
