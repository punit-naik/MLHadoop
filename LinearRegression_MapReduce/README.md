# LinearRegression_MapReduce

Iterative **batch gradient descent** linear regression implemented from scratch on Apache Hadoop MapReduce.

## Mathematical Overview

Given training examples `(x_1, ..., x_d, y)` and bias term `x_0 = 1`, the model predicts:

```text
h(x) = theta_0 + theta_1 * x_1 + ... + theta_d * x_d
```

Each iteration performs one exact batch gradient descent update across the entire dataset of size `M`:

```text
theta_j := theta_j + (alpha / M) * sum_i (y_i - h(x_i)) * x_{i,j}
```

## How MapReduce Executes It

1. **Mapper (`thetaMAP`)** — Reads the current parameter vector `theta` from job configuration, accumulates partial gradient sums `sum (y - h(x)) * x_j` and the local `sampleCount` across the split, and emits `theta<j>\t<gradSum>,<sampleCount>` in `cleanup()`.
2. **Reducer (`thetaREDUCE`)** — Sums partial gradient totals and sample counts across all mappers to obtain the exact global average gradient, then writes the updated parameter `theta<j>\t<updatedTheta>`.
3. **Driver (`Driver`)** — Loops for `iterations` passes, reading all `part-*` files back by numeric parameter index (`theta0`, `theta1`, ..., `theta10`, ...) before starting the next iteration.

## Input Format

One comma-separated training record per line with the target value `y` in the last column:

```text
x1,x2,...,xd,y
```

Sample (`input/linear.txt`):

```text
1,1
2,2
3,3
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `numFeatures` | Number of input features `d` (excluding bias term and target `y`) |
| 2 | `alpha` | Learning rate |
| 3 | `iterations` | Number of gradient descent passes |
| 4 | `inputPath` | HDFS path to training CSV |
| 5 | `outputPath` | HDFS output directory for learned `theta` values |

## Build, Test, and Run

```bash
mvn -pl LinearRegression_MapReduce test
mvn -pl LinearRegression_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar LinearRegression_MapReduce/target/linear-regression-mr-1.0.0-SNAPSHOT.jar \
  Driver 1 0.02 40 /input/linear.txt /output/linreg
```

## Scaling Notes for Large Datasets

- **In-mapper aggregation:** `thetaMAP` emits only `d + 1` summary records per split instead of one record per training example, minimizing shuffle volume.
- **DistributedCache parameters:** Current `theta` values are staged to a temporary HDFS file and distributed via `job.addCacheFile(...)` (cleaned up automatically in `finally`), avoiding `job.xml` bloat on high-dimensional models.
- **Exact batch updates:** Summing both `gradSum` and `sampleCount` guarantees identical updates regardless of how many splits or mappers run.

## Notes

- Choose `alpha` small enough for the scale of your feature values; unscaled large features require a smaller learning rate to avoid divergence.
- Parameter keys are parsed by numeric index so models with 10 or more features preserve exact ordering.
