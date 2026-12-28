# MatrixMultiplication_MapReduce

Multiplies matrix `A` (`m × n`) and matrix `B` (`n × p`) on Apache Hadoop MapReduce.

## Input Format

- Rows of `A`: `A,a_i0,a_i1,...,a_i{n-1},i`
- Columns of `B`: `B,b_0j,b_1j,...,b_{n-1}j,j`

## Build & Test

```bash
mvn -pl MatrixMultiplication_MapReduce test
```

## Usage

```bash
hadoop jar MatrixMultiplication_MapReduce/target/matrix-multiplication-mr-1.0.0-SNAPSHOT.jar \
  MatMulDriver <m> <n> <p> <inputPath> <outputPath>
```

Outputs `i,j,value` for every cell of `C = A × B`.
