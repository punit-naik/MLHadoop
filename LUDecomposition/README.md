# LUDecomposition

Decomposes a square matrix `A` into a unit lower triangular matrix `L` and an upper triangular matrix `U` satisfying `A = L * U` using **naive Gaussian elimination** on Apache Hadoop MapReduce.

## Mathematical Overview

At each elimination step `n = 0, 1, ..., N - 2`, every row `i > n` is updated using row `n` as the pivot row:

```text
m_{i,n} = A[i][n] / A[n][n]                    (stored in L[i][n])
A[i][j] = A[i][j] - m_{i,n} * A[n][j]          for j = n + 1 .. N - 1
A[i][n] = 0.0                                  (explicitly clamped)
```

Setting `L[i][i] = 1.0` and `L[i][j] = 0.0` for `j > i` yields a unit lower triangular `L` and an upper triangular `U` such that `L * U = A`.

## How the Code Works (Step-by-Step)

The driver (`lud.naiveGaussian.lud_driver`) orchestrates four clearly separated stages:

1. **Row counting (`runTotalRecordsStep` -> `total_records_driver`)**
   - Counts total rows `N` across all input splits using a map-side combiner and single reducer, then sums across all `part-*` files.
   - Fails fast with `IOException` if the input matrix is empty.
2. **Pivot staging (`stageValidatedPivotRow` -> `Utils.findRowInHDFS` + `Utils.storeToHDFS`)**
   - Scans all `part-*` files from the previous stage for row `n`, skipping lower-triangular multiplier keys (which contain a comma, e.g., `2,1`).
   - Verifies that the row has exactly `N` columns (square matrix) and that `|pivotRow[n]| >= 1e-12`.
   - Writes the pivot row to `<outputPath>/tmp-pivots/pivot-<n>.txt` on HDFS instead of stuffing it into `Configuration` (`job.xml`), so wide matrices never bloat job configuration payloads or hit RPC size limits.
3. **Map-only elimination pass (`runEliminationStep` -> `lud_mapper`)**
   - Shares the pivot file with all mappers via `job.addCacheFile(...)` (loaded once in `setup()` via `Utils.openCacheFile`, using the localized symlink in cluster mode and `FileSystem.open()` in local mode).
   - Uses primitive `double[]` arrays (no boxed `Double[]` overhead) and updates only columns `j > n`, clamping `rowElements[n] = 0.0`.
   - Multiplier entries (`"row,col"`) and already-finalized rows (`row <= n`) pass through unchanged.
   - Output is written to `tmp-run-<n>` (or `after-<N-1>-runs` on the final iteration).
4. **Component merge (`runMergeComponentStep` -> `merge_results_driver`)**
   - Runs two single-reducer merge jobs using numeric secondary sorting (`TextPair`, `TextPairComparator`, `NaturalKeyGroupingComparator`) and sign-bit-masked partitioning (`TextPairPartitioner`).
   - `upper=false` gathers all `"row,col"` multiplier entries (plus a sentinel for row `0`, supporting `1 x 1` matrices), sets `L[row][row] = 1.0`, and writes `<outputPath>/LU_Components/L/part-r-00000`.
   - `upper=true` gathers all integer row keys and writes `<outputPath>/LU_Components/U/part-r-00000`.
5. **Intermediate cleanup (`cleanupIntermediates`)**
   - By default, deletes `tmp-run-*` and `tmp-pivots` after both `L` and `U` succeed so large matrices do not accumulate redundant HDFS copies.
   - Set `-Dlud.keep.intermediates=true` (or `conf.setBoolean("lud.keep.intermediates", true)`) to inspect intermediate runs.

### Worked Example (`input/test_input_4x4.txt`)

Input matrix `A`:

```text
0 1,5,0,0
1 2,12,5,0
2 0,4,13,5
3 0,0,6,11
```

After `n = 0` (pivot row `0`, diagonal `1`), row `1` emits multiplier `1,0 -> 2.0` and updates to `0.0,2.0,5.0,0.0`. After `n = 1` (diagonal `2.0`), row `2` emits `2,1 -> 2.0` and updates to `0.0,0.0,3.0,5.0`. After `n = 2` (diagonal `3.0`), row `3` emits `3,2 -> 2.0` and updates to `0.0,0.0,0.0,1.0`.

Final merged outputs:

```text
# L (LU_Components/L/part-r-00000)
0 1.0,0.0,0.0,0.0
1 2.0,1.0,0.0,0.0
2 0.0,2.0,1.0,0.0
3 0.0,0.0,2.0,1.0

# U (LU_Components/U/part-r-00000)
0 1,5,0,0
1 0.0,2.0,5.0,0.0
2 0.0,0.0,3.0,5.0
3 0.0,0.0,0.0,1.0
```

## Scaling Notes for Large Matrices

- **Complexity:** `N - 1` sequential map-only elimination jobs (no shuffle between steps), `O(N^2)` HDFS I/O per pass, and `O(N^3)` total floating-point operations.
- **Configuration size:** Pivot rows travel through the distributed cache instead of `job.xml`.
- **Disk usage:** Enable default cleanup (`lud.keep.intermediates=false`) so peak HDFS storage stays bounded to two matrix generations (`currentInput` and `stepOutput`) plus `L`/`U`.
- **Numeric ordering:** `TextPair.compareToken` parses integer indices numerically so row `2` always sorts before row `10`.
- **Shared `FileSystem` safety:** `Utils` never calls `fs.close()` on the cached `FileSystem` instance returned by `Path.getFileSystem(conf)`.

## Limitations

- Uses **naive Gaussian elimination** without partial pivoting (`P * A = L * U`), so matrices requiring row swaps or containing zero pivots (`|a[n][n]| < 1e-12`) throw an `ArithmeticException` instead of silently producing `NaN` or `Infinity`.
- Requires a square `N x N` matrix with contiguous 0-indexed row keys `0 .. N - 1`.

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

Submit to Hadoop (or the Docker cluster via `./docker/scripts/run-job.sh`):

```bash
hadoop jar LUDecomposition/target/lu-decomposition-1.0.0-SNAPSHOT.jar \
  /input/matrix.txt /output/lu
```
