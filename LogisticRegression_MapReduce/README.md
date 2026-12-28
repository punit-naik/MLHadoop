# LogisticRegression_MapReduce

Iterative **batch gradient descent** binary logistic regression implemented from scratch on Apache Hadoop MapReduce.

## Mathematical Overview

Given feature vector `x = (1, x_1, ..., x_d)` and binary label `y in {0, 1}`, the model estimates `P(y = 1 | x)` using a numerically stable sigmoid function:

```text
z    = theta_0 + theta_1 * x_1 + ... + theta_d * x_d
h(x) = 1 / (1 + exp(-z))        when z >= 0
h(x) = exp(z) / (1 + exp(z))    when z < 0
```

Each iteration applies one exact global gradient ascent step on the log-likelihood across all `M` training examples:

```text
theta_j := theta_j + (alpha / M) * sum_i (y_i - h(x_i)) * x_{i,j}
```

## How MapReduce Executes It

1. **Mapper (`thetaMAP`)** — Evaluates `h(x)` for every record in the split, accumulates partial gradient sums and the local `sampleCount`, and emits `theta<j>\t<gradSum>,<sampleCount>` in `cleanup()`.
2. **Reducer (`thetaREDUCE`)** — Aggregates partial gradients and counts globally and emits updated `theta<j>\t<updatedTheta>`.
3. **Driver (`Driver`)** — Repeats for `iterations` passes, parsing `part-*` files back by numeric parameter index (`theta0`, `theta1`, ..., `theta10`, ...).

## Input Format

One comma-separated training record per line with binary label `0` or `1` in the last column:

```text
x1,x2,...,xd,y
```

Sample (`input/diabetes.txt`):

```text
1,85,66,29,0,26.6,0.351,31,0
8,183,64,0,0,23.3,0.672,32,1
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `numFeatures` | Number of input features `d` (excluding bias term and label `y`) |
| 2 | `alpha` | Learning rate |
| 3 | `iterations` | Number of gradient descent passes |
| 4 | `inputPath` | HDFS path to training CSV |
| 5 | `outputPath` | HDFS output directory for learned `theta` values |

## Build, Test, and Run

```bash
mvn -pl LogisticRegression_MapReduce test
mvn -pl LogisticRegression_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar LogisticRegression_MapReduce/target/logistic-regression-mr-1.0.0-SNAPSHOT.jar \
  Driver 8 0.0001 20 /input/diabetes.txt /output/logreg
```

## Scaling Notes for Large Datasets

- **In-mapper aggregation:** `thetaMAP` emits only `d + 1` summary records per split regardless of input size.
- **DistributedCache parameters:** Current `theta` values are staged in HDFS and distributed via `job.addCacheFile(...)` (removed automatically in `finally`).
- **Exact batch updates:** Global sums of gradients and counts produce exact batch gradient steps across any split layout.

## Notes

- Branching the sigmoid computation for `z >= 0` vs `z < 0` prevents `Math.exp()` overflow on large magnitudes.
- Unscaled datasets (like `diabetes.txt`) should use a small learning rate or feature normalization.
