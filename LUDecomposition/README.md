# LUDecomposition

Decomposes a square matrix `A` into its unit lower triangular matrix **`L`** and upper triangular matrix **`U`** (`A = L * U`) using **naive Gaussian elimination** on Apache Hadoop MapReduce.

## Input & Output Format

Both input and output matrices use 0-indexed tab-separated rows with comma-separated numeric elements:

```text
<row_index>\t<elem_0>,<elem_1>,...,<elem_{N-1}>
```

Example (`input/test_input_4x4.txt`):

```text
0	1,5,0,0
1	2,12,5,0
2	0,4,13,5
3	0,0,6,11
```

Final outputs are written under `<output_path>`:

- `<output_path>/LU_Components/L/part-r-00000` — unit lower triangular matrix `L`
- `<output_path>/LU_Components/U/part-r-00000` — upper triangular matrix `U`
- `<output_path>/after-<N-1>-runs` — final pre-merge elimination output

## Algorithm

1. Counts matrix size `N` via `total_records_driver`.
2. For each pivot `n = 0 .. N-2`, locates pivot row `n` across all splits, checks that the diagonal pivot is non-zero, and runs a map-only elimination pass (`lud_mapper`) updating rows `row > n` and emitting multipliers `(row,n) -> multiplier`.
3. Runs two merge jobs (`merge_results_driver`) with numeric secondary sorting (`TextPair`, `TextPairComparator`, `NaturalKeyGroupingComparator`) and a single reducer to emit sorted `L` and `U` files.

## Limitations

- Uses **naive Gaussian elimination** (no partial pivoting), so zero pivots (`|a[n][n]| < 1e-12`) raise an `ArithmeticException` instead of silently producing `NaN`/`Infinity`.
- Requires a square `N × N` matrix with 0-indexed rows `0 .. N-1`.

## Build & Test

From the repository root:

```bash
mvn -pl LUDecomposition test
mvn -pl LUDecomposition package
```

## Usage

```bash
hadoop jar LUDecomposition/target/lu-decomposition-1.0.0-SNAPSHOT.jar \
  lud.naiveGaussian.lud_driver <inputPath> <outputPath>
```
