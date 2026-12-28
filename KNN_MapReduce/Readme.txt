# KNN_MapReduce

Distributed K-Nearest Neighbors (KNN) classifier implemented on Apache Hadoop MapReduce.

## Input Format

- Query file: space-separated numeric feature values on a single line (e.g., `5.1 3.5 1.4 0.2`).
- Training file: space-separated numeric features followed by the class label (optional surrounding quotes stripped).

## Build & Test

```bash
mvn -pl KNN_MapReduce test
```

## Usage

```bash
hadoop jar KNN_MapReduce/target/knn-mr-1.0.0-SNAPSHOT.jar \
  Driver <queryFile> <entityName> <trainingPath> <outputPath> [k=3]
```

Each mapper emits its local top-`k` `(distance, label)` pairs; the single reducer merges them globally using numeric distance ordering and breaks ties in favor of the closest neighbor.
