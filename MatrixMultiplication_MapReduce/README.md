# MatrixMultiplication_MapReduce

Computes the matrix product `C = A * B`, where `A` has dimensions `m x n` and `B` has dimensions `n x p`, using Apache Hadoop MapReduce.

## Mathematical Overview

Each output cell `C[i][j]` is the dot product of row `i` of `A` and column `j` of `B`:

```text
C[i][j] = sum_{k=0..n-1} A[i][k] * B[k][j]
```

## How MapReduce Executes It

1. **Mapper (`MatMulMap`)** — Validates each record has `n + 2` comma-separated tokens (`<A|B>`, `n` numeric entries, and the row/column index):
   - For row `i` of `A`, emits `<i,col>\tA,<rowValues>` for every `col in 0 .. p - 1`.
   - For column `j` of `B`, emits `<row,j>\tB,<colValues>` for every `row in 0 .. m - 1`.
2. **Reducer (`MatMulReduce`)** — Collects vector `A[i,*]` and vector `B[*,j]` for output key `(i,j)`, computes their dot product in `double` precision, and outputs `i,j,value`.

## Input and Output Format

- **Input:** Rows of `A` (tagged `A`, indexed by row `i`) and columns of `B` (tagged `B`, indexed by column `j`):

```text
A,1,2,3,0
A,3,4,5,1
A,5,6,7,2
B,2,12,4,0
B,3,1,4,1
```

- **Output:** One cell per line (`row,col,value`):

```text
0,0,38.0
0,1,17.0
1,0,74.0
1,1,33.0
2,0,110.0
2,1,49.0
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `m` | Number of rows in matrix `A` |
| 2 | `n` | Shared inner dimension (columns in `A`, rows in `B`) |
| 3 | `p` | Number of columns in matrix `B` |
| 4 | `inputPath` | HDFS path to matrix input file |
| 5 | `outputPath` | HDFS output directory |

## Scaling Notes for Large Matrices

- **Primitive `double[]` dot products:** `MatMulReduce` accumulates vectors into primitive arrays instead of boxed `HashMap<Integer, Double>` objects, reducing heap usage and GC pressure.
- **Shuffle cost:** Each row of `A` is replicated `p` times and each column of `B` is replicated `m` times; for very large sparse matrices, switch to coordinate-entry (`i,k,val`) two-pass multiplication.

## Build, Test, and Run

```bash
mvn -pl MatrixMultiplication_MapReduce test
mvn -pl MatrixMultiplication_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar MatrixMultiplication_MapReduce/target/matrix-multiplication-mr-1.0.0-SNAPSHOT.jar \
  MatMulDriver 3 3 2 /input/matrices.txt /output/matmul
```
