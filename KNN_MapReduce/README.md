# KNN_MapReduce

Distributed **K-Nearest Neighbors (KNN)** classifier implemented on Apache Hadoop MapReduce.

## Algorithm Overview

Given a query feature vector `q` and a training set of labeled feature vectors `(x_i, label_i)`:

1. Computes the Euclidean distance `d(q, x_i) = sqrt(sum_j (q_j - x_{i,j})^2)`.
2. Keeps only the `k` closest training examples globally across all splits.
3. Predicts the majority class label among those `k` neighbors. Ties are broken deterministically in favor of the closest neighbor (ascending distance order).

## How MapReduce Executes It

1. **Driver (`Driver`)** — Reads the query vector from `queryFile` and stores its features, `k`, and entity name in job configuration.
2. **Mapper (`Map`)** — Computes typed `(double distance, String label)` records for its split, sorts numerically by `distance`, and emits up to the local top `k` candidates as `<1>\t<distance>\t<label>` in `cleanup()`.
3. **Reducer (`Reduce`)** — Merges local top-`k` candidates from every mapper, sorts globally by numeric `distance`, takes the global top `k`, counts labels, and writes the predicted class.

## Input and Output Format

- **Query file:** One line of space-separated numeric features:

```text
5.1 3.5 1.4 0.2
```

- **Training file:** Space-separated numeric features followed by the class label (optional surrounding quotes are stripped):

```text
5.1 3.5 1.4 0.2 "setosa"
4.9 3 1.4 0.2 "setosa"
```

- **Output:** Single prediction line:

```text
flower1 belongs to the species of setosa
```

## CLI Arguments

| Position | Argument | Required | Description |
| --- | --- | --- | --- |
| 1 | `queryFile` | Yes | HDFS path to the query feature vector |
| 2 | `entityName` | Yes | Display name used in the output sentence |
| 3 | `trainingPath` | Yes | HDFS path to the labeled training dataset |
| 4 | `outputPath` | Yes | HDFS output directory |
| 5 | `k` | No | Number of nearest neighbors (default: `3`) |

## Build, Test, and Run

```bash
mvn -pl KNN_MapReduce test
mvn -pl KNN_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar KNN_MapReduce/target/knn-mr-1.0.0-SNAPSHOT.jar \
  Driver /input/query.txt flower1 /input/iris_training_data.txt /output/knn 3
```

## Scaling Notes for Large Training Sets

- **Bounded `O(k)` memory:** Both `Map` and `Reduce` maintain a max-heap (`PriorityQueue`) of size `k`, reducing complexity from `O(M log M)` to `O(M log k)` per split and avoiding out-of-memory failures on huge training sets.
- **Minimal shuffle traffic:** Each mapper emits at most `k` records instead of the entire training split.
- **DistributedCache query:** The query vector is distributed via `job.addCacheFile(...)` instead of being copied into `job.xml`.

## Notes

- Preserves digits and punctuation inside class labels (for example `class.2` or `class_10`).
- Handles splits and datasets containing fewer than `k` training records without crashing.
