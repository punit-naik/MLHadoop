# KMeansClustering_MapReduce

Iterative **K-Means clustering** and final point classification implemented for arbitrary dimensionality `D` on Apache Hadoop MapReduce.

## Algorithm Overview

1. **Initialization** — Reads `K` initial `D`-dimensional centroids from the seed file located at `<outputPath>`.
2. **Iterative Centroid Update** (repeats until convergence or `maxIterations`):
   - **Mapper (`KMeansCentroidCalculationMap`)** — Computes Euclidean distance from each point to all `K` centroids, picks the nearest centroid, and emits `<centroidVector>\t<pointVector>|1`.
   - **Combiner (`KMeansCentroidCombiner`)** — Sums coordinate vectors and weights locally (`<sumVector>|<count>`) so unequal splits never distort the global mean.
   - **Reducer (`KMeansCentroidCalculationReduce`)** — Sums all partial vector totals and weights globally, then emits `<oldCentroid>\t<newMeanCentroid>`.
   - **Convergence Check** — Stops when every centroid moved by Euclidean distance `<= 0.0002` (empty clusters retain their previous position).
3. **Final Classification Pass** — Runs one final job with `classify_mode=true` and `KMeansClassificationReduce` to output every point assigned to its final centroid: `<centroidVector>\t<pointVector>`.

## Input and Seed Format

- **Input points:** One or more `D`-dimensional CSV points per line separated by `|`:

```text
1,1|2,2|3,3|4,4
10,10|20,20|30,30|40,40
```

- **Initial seed file at `<outputPath>`:** Tab-separated `<oldCentroid>\t<initialCentroid>` pairs:

```text
0,0	5,5
0,0	90,90
```

## CLI Arguments

| Position | Argument | Required | Description |
| --- | --- | --- | --- |
| 1 | `numCenters` | Yes | Number of clusters `K` |
| 2 | `dimension` | Yes | Dimensionality `D` of each point |
| 3 | `inputPath` | Yes | HDFS path to input points |
| 4 | `outputPath` | Yes | Initial seed file path; replaced by iteration outputs and final classification |
| 5 | `maxIterations` | No | Maximum iteration cap (default: `100`) |

## Build, Test, and Run

```bash
mvn -pl KMeansClustering_MapReduce test
mvn -pl KMeansClustering_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar KMeansClustering_MapReduce/target/kmeans-clustering-mr-1.0.0-SNAPSHOT.jar \
  KMeansCentroidCalculationDriver_ClassificationDriver \
  3 2 /input/points.txt /output/kmeans 100
```

## Scaling Notes for Large Datasets

- **Shared `VectorAccumulator`:** Both `KMeansCentroidCombiner` and `KMeansCentroidCalculationReduce` share the same weighted coordinate accumulator, keeping shuffle traffic at `O(K)` vectors per mapper split.
- **Exact weighted means:** Combining `<sumVector>|<count>` preserves exact global centroids even when input splits contain wildly different point counts.
- **Iteration cap:** `maxIterations` (default `100`) prevents unbounded runs on oscillating datasets.

## Notes

- Uses Euclidean distance (`sqrt(sum((a_d - b_d)^2))`) rather than signed coordinate sums so equal-and-opposite movements cannot trigger premature convergence.
- Supports any positive dimensionality `D` without hardcoded 2D arrays.
