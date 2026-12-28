# LUDecomposition

Decomposes a square matrix `A` into a unit lower triangular matrix `L` and an upper triangular matrix `U` satisfying `A = L * U` using **naive Gaussian elimination** on Apache Hadoop MapReduce.

## Mathematical Overview

At each elimination step `n = 0, 1, ..., N - 2`, every row `i > n` is updated using row `n` as the pivot row:

- Multiplier stored in `L`: `m_{i,n} = A[i][n] / A[n][n]`
- Row update in `U`: `A[i][j] = A[i][j] - m_{i,n} * A[n][j]` for all columns `j`

Setting `L[i][i] = 1` and `L[i][j] = 0` for `j > i` yields a unit lower triangular `L` and an upper triangular `U` such that `L * U = A`.

## Architecture and Pipeline

1. **Row Counting (`total_records_driver`)** — Counts total rows `N` across all input splits and sums across all `part-*` output files.
2. **Iterative Elimination (`lud_driver` / `lud_mapper`)** — For each pivot `n = 0 .. N - 2`:
   - Reads pivot row `n` across all `part-*` files from the previous stage via `Utils.findRowInHDFS`.
   - Validates that the matrix is square (`N` columns) and that `|pivot| >= 1e-12`.
   - Launches a synchronized map-only job that updates rows `row > n`, emits lower-triangular entries `(row,n) -> multiplier`, and passes rows `row <= n` and existing `L` entries through unchanged.
3. **Component Merging (`merge_results_driver`)** — Runs two single-reducer merge jobs using numeric secondary sorting (`TextPair`, `TextPairComparator`, `NaturalKeyGroupingComparator`) and non-negative partitioning (`TextPairPartitioner`):
   - `upper=false` writes the unit lower triangular matrix `L` to `<outputPath>/LU_Components/L`.
   - `upper=true` writes the upper triangular matrix `U` to `<outputPath>/LU_Components/U`.

## Input and Output Format

Both input and output matrices use 0-indexed rows with a tab separating the row index from comma-separated numeric values:

```text
0	1,5,0,0
1	2,12,5,0
2	0,4,13,5
3	0,0,6,11
```

Outputs generated under `<outputPath>`:

- `<outputPath>/total_records` — row count job output
- `<outputPath>/after-<N-1>-runs` — final pre-merge elimination output (contains updated `U` rows and `L` multiplier entries)
- `<outputPath>/LU_Components/L/part-r-00000` — unit lower triangular matrix `L`
- `<outputPath>/LU_Components/U/part-r-00000` — upper triangular matrix `U`

## Project Structure

```text
LUDecomposition/
├── pom.xml
├── input/
│   └── test_input_4x4.txt
├── src/lud/
│   ├── Utils.java
│   ├── io/
│   │   ├── LongAndTextWritable.java
│   │   ├── NaturalKeyGroupingComparator.java
│   │   ├── TextPair.java
│   │   ├── TextPairComparator.java
│   │   └── TextPairPartitioner.java
│   └── naiveGaussian/
│       ├── initial_input_mapper.java
│       ├── lud_driver.java
│       ├── lud_mapper.java
│       ├── lud_reducer.java
│       ├── mergeResults/
│       └── totalRecords/
└── test/lud/
    └── LUDecompositionTest.java
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `inputPath` | HDFS path to the input `N x N` matrix file |
| 2 | `outputPath` | Base HDFS output directory |

## Build, Test, and Run

```bash
mvn -pl LUDecomposition test
mvn -pl LUDecomposition package
```

Submit to Hadoop:

```bash
hadoop jar LUDecomposition/target/lu-decomposition-1.0.0-SNAPSHOT.jar \
  lud.naiveGaussian.lud_driver /input/matrix.txt /output/lu
```

## Limitations

- Implements **naive Gaussian elimination** without partial pivoting (`P * A = L * U`), so matrices requiring row swaps or containing zero pivots (`|a[n][n]| < 1e-12`) throw an `ArithmeticException` instead of producing `NaN` or `Infinity`.
- Requires a square matrix with contiguous 0-indexed row keys `0 .. N - 1`.
