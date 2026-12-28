# Top_N_MapReduce

Finds the **exact global top-`N` keys** ranked by summed integer count across all Apache Hadoop MapReduce splits.

## Why No Local Top-`N` Truncation in the Mapper

Truncating each mapper to its local top `N` before global summing can silently drop keys that rank just below `N` in every individual split yet have the highest combined total across splits.

Instead, this implementation uses:

1. **Mapper (`Top_N_Mapper`)** — Aggregates local integer sums per key in a per-task `HashMap` and emits every unique key's partial sum `(key, IntWritable(localSum))` in `cleanup()`.
2. **Reducer (`Top_N_Reducer`)** — Sums partial totals globally for every key, sorts entries by descending total count (breaking ties lexicographically by key), and emits strictly the first `N` entries as `<key>,<totalCount>`.

## Input and Output Format

- **Input:** One `<key>,<integerCount>` entry per line. The **last** comma separates the count from the key, so keys containing commas, `=`, `{`, or `}` are supported safely:

```text
A,2
B,2
MID,9
x,y,10
```

- **Output:** Up to `N` lines sorted by descending total count:

```text
MID,18
B,11
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `N` | Number of top entries to emit |
| 2 | `inputPath` | HDFS path to input file or directory |
| 3 | `outputPath` | HDFS output directory |

## Build, Test, and Run

```bash
mvn -pl Top_N_MapReduce test
mvn -pl Top_N_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar Top_N_MapReduce/target/top-n-mr-1.0.0-SNAPSHOT.jar \
  Top_N_Driver 5 /input/items.txt /output/top-n
```

## Scaling Notes for Large Inputs

- **In-mapper aggregation:** `Top_N_Mapper` emits only one summed record per unique key per split instead of one record per input line.
- **Bounded `O(N)` heap selection:** `Top_N_Reducer` uses a min-heap (`PriorityQueue`) of size `N` (`O(K log N)` time) instead of sorting all `K` unique keys.

## Notes

- Empty input files succeed cleanly and produce an empty `part-r-00000`.
- Passing `N <= 0` produces zero output rows.
