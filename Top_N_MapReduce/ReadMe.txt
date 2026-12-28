# Top_N_MapReduce

Finds the exact global top-`N` keys by summed integer value across Apache Hadoop MapReduce splits.

## Input Format

One `<key>,<integerCount>` entry per line (keys may contain commas, `=`, `{`, or `}` because the last comma separates the count).

## Build & Test

```bash
mvn -pl Top_N_MapReduce test
```

## Usage

```bash
hadoop jar Top_N_MapReduce/target/top-n-mr-1.0.0-SNAPSHOT.jar \
  Top_N_Driver <N> <inputPath> <outputPath>
```

Mappers sum counts locally without premature truncation; the reducer sums globally and outputs strictly the top `N` entries (`key,total`) sorted by descending count.
