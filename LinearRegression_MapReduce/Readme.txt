# LinearRegression_MapReduce

Iterative batch gradient descent linear regression implemented on Apache Hadoop MapReduce.

## Input Format

Comma-separated numeric values per line with the target variable in the last column:

```text
x1,x2,...,xd,y
```

## Build & Test

```bash
mvn -pl LinearRegression_MapReduce test
```

## Usage

```bash
hadoop jar LinearRegression_MapReduce/target/linear-regression-mr-1.0.0-SNAPSHOT.jar \
  Driver <numFeatures> <alpha> <iterations> <inputPath> <outputPath>
```

Each iteration accumulates `(y - h(x)) * x_i` and sample counts in `thetaMAP`, aggregates exact global batch gradients in `thetaREDUCE`, and parses output parameters by numeric index (`theta0`, `theta1`, ..., `theta10`, ...).
