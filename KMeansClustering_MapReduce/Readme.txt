# KMeansClustering_MapReduce

Iterative K-Means clustering and point classification implemented on Apache Hadoop MapReduce for arbitrary dimensionality `D`.

## Input & Seed Format

- Input points: `|`-delimited `D`-dimensional CSV points per line (e.g., `1,1|2,2|3,3`).
- Initial seed file at `<outputPath>`: tab-separated `<old_centroid>\t<initial_centroid>` lines.

## Build & Test

```bash
mvn -pl KMeansClustering_MapReduce test
```

## Usage

```bash
hadoop jar KMeansClustering_MapReduce/target/kmeans-clustering-mr-1.0.0-SNAPSHOT.jar \
  KMeansCentroidCalculationDriver_ClassificationDriver \
  <numCenters> <dimension> <inputPath> <outputPath> [maxIterations]
```

Uses a dedicated weighted combiner (`KMeansCentroidCombiner`), Euclidean convergence checks, arbitrary-dimension vector parsing, and a `maxIterations` safeguard (default `100`).
