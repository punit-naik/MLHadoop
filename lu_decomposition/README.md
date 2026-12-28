# lu_decomposition (Deprecated)

> **Deprecated:** This legacy implementation is superseded by [`LUDecomposition`](../LUDecomposition/README.md). It is kept for historical reference and has been patched so its build and tests pass.

Decomposes a square matrix `A` into `L` and `U` (`A = L * U`) via naive Gaussian elimination using separate `FindNthRow`, elimination, and merge MapReduce jobs.

## Build & Test

```bash
mvn -pl lu_decomposition test
```

## Usage

```bash
hadoop jar lu_decomposition/target/lu-decomposition-legacy-1.0.0-SNAPSHOT.jar \
  lu_decomposition.naive_gausssian.lud_driver <inputPath> <outputPath>
```

Final outputs are written to `<outputPath>-merged/lower` and `<outputPath>-merged/upper`.
