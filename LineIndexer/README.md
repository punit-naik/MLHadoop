# LineIndexer

LineIndexer is a Hadoop MapReduce pipeline that implements functionality similar to Apache Spark's `zipWithIndex()` for large text files stored in HDFS. It assigns a **zero-based global line number** to every line across single files, multi-split files, and multi-file input directories.

## Problem Statement

Hadoop splits large input files into byte-range chunks (`FileSplit`) and processes each split independently in parallel mappers. Because a mapper only sees its own split, it does not know how many lines appeared in earlier splits or earlier files.

## Architecture and Pipeline

LineIndexer solves this with two MapReduce jobs and a driver-side prefix-sum (scan) step:

1. **Job 1 (`LineCountJob` / `SplitLineCountMapper`)** — Map-only job (`0` reducers).
   - Computes each split's canonical identifier as `<fileName>_<splitStart>`.
   - Counts all lines in that split and emits `<splitId>\t<lineCount>` in `cleanup()`.
2. **Offset Builder (`OffsetFileBuilder`)** — Driver-side prefix sum.
   - Reads every `part-*` output file from Job 1.
   - Parses each split identifier into `(fileName, numeric splitStart)` and sorts splits in a `TreeMap` by filename lexicographically, then byte offset numerically.
   - Computes the cumulative running total across splits and writes `<splitId>\t<globalStartIndex>` to `<tempDir>/split_offsets.txt`.
3. **Job 2 (`LineIndexJob` / `LineIndexingMapper` / optional `IndexReducer`)** — Global indexing.
   - Loads `split_offsets.txt` from the Hadoop distributed cache (via localized working-directory symlink in cluster mode, falling back to `FileSystem.open()` in local mode).
   - Tracks a per-mapper `localIndex` starting at `0` and emits `globalIndex = splitOffset + localIndex` paired with the line text.
   - Uses `1` reducer (`IndexReducer`) when `sortedOutput` is `true` for globally ordered output, or `0` reducers when `sortedOutput` is `false` for map-only throughput.

## Input and Output Format

- **Input:** Plain-text file or directory of splittable text files.
- **Output:** Tab-separated zero-based index and original line content:

```text
0 first line
1 second line
2 third line
```

## Project Structure

```text
LineIndexer/
├── pom.xml
├── input/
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

## CLI Arguments

| Position | Argument | Required | Description |
| --- | --- | --- | --- |
| 1 | `inputPath` | Yes | HDFS path to input file or directory |
| 2 | `tempDir` | Yes | Working directory for Job 1 counts and `split_offsets.txt` |
| 3 | `finalOutputDir` | Yes | Output directory for indexed lines |
| 4 | `sortedOutput` | No | `true` (default) for globally sorted output, `false` for map-only |

## Build, Test, and Run

From the repository root:

```bash
mvn -pl LineIndexer test
mvn -pl LineIndexer package
```

Submit to Hadoop:

```bash
hadoop jar LineIndexer/target/line-indexer-1.0.0-SNAPSHOT.jar \
  com.lineindexer.LineIndexerDriver \
  /input/hugefile.txt /tmp/lineindexer-work /output/indexed-file true
```

## Scaling Notes for Large Files

- **Job 1 overhead:** Zero shuffle (`numReduceTasks=0`); emits exactly one record per split.
- **Job 2 memory (`O(1)`):** `LineIndexingMapper.setup()` streams `split_offsets.txt` and returns immediately once its `splitId` is matched, avoiding a full `HashMap` allocation in every mapper.
- **Small-files mode:** Set `-Dlineindexer.combine.splits=true` (or `conf.setBoolean("lineindexer.combine.splits", true)`) to use `CombineTextInputFormat` across both jobs, packing many small files into fewer splits and shrinking Job 1 outputs and `split_offsets.txt`.
- **Temp cleanup:** Deletes `tempDir` after Job 2 succeeds unless `lineindexer.keep.temp=true` is set in Hadoop configuration.
- **Avoid the single-reducer bottleneck:** Pass `sortedOutput=false` on multi-terabyte files to stay 100% map-only.

## Key Properties and Limitations

- Handles arbitrary filenames (including filenames containing underscores), multi-file directories without offset collisions, and multi-split files.
- Non-splittable codecs (such as gzip) produce a single split per file.
- Global sorting uses a single reducer, which can become a bottleneck on extremely large datasets; pass `false` for `sortedOutput` to stay map-only.
