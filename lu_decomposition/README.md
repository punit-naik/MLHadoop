# lu_decomposition (Deprecated)

> **Deprecated:** This legacy implementation is superseded by [LUDecomposition](../LUDecomposition/README.md). It is kept for historical reference and has been patched so its build and tests pass.

## Overview

Decomposes a square matrix `A` into a unit lower triangular matrix `L` and an upper triangular matrix `U` (`A = L * U`) using naive Gaussian elimination across separate MapReduce jobs for every step:

1. `TotalRecords` — counts matrix size `N`.
2. `FindNthRow` — scans all splits to extract pivot row `n` for each iteration `n = 0 .. N - 2`.
3. `lud_mapper` — performs one map-only elimination pass per pivot, passing rows `row <= n` through unchanged and updating rows `row > n`.
4. `MergeResults` — merges elimination outputs using numeric secondary sorting into `<outputPath>-merged/lower` (`L`) and `<outputPath>-merged/upper` (`U`).

## Input and Output Format

Input rows use 0-indexed tab-separated row numbers with comma-separated numeric values:

```text
0	1,5,0,0
1	2,12,5,0
2	0,4,13,5
3	0,0,6,11
```

Final outputs are written to `<outputPath>-merged/lower/part-r-00000` and `<outputPath>-merged/upper/part-r-00000`.

## Build, Test, and Run

```bash
mvn -pl lu_decomposition test
mvn -pl lu_decomposition package
```

Submit to Hadoop:

```bash
hadoop jar lu_decomposition/target/lu-decomposition-legacy-1.0.0-SNAPSHOT.jar \
  lu_decomposition.naive_gausssian.lud_driver /input/matrix.txt /output/lu-legacy
```

## Differences from `LUDecomposition`

- Runs an extra `FindNthRow` MapReduce job on every iteration instead of scanning the previous output directly from the driver.
- Passes pivot rows via `Configuration` instead of the distributed cache and does not clean up `*-run-*` intermediate directories automatically.
- Does not reject zero pivots before launching the elimination job (fails inside `lud_mapper` instead).
- For new or large-matrix work, use [LUDecomposition](../LUDecomposition/README.md).
