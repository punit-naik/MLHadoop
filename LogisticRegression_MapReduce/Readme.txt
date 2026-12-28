# LogisticRegression_MapReduce

Iterative batch gradient descent logistic regression implemented on Apache Hadoop MapReduce.

## Input Format

Comma-separated numeric features with a binary label (`0` or `1`) in the last column:

```text
x1,x2,...,xd,y
```

## Build & Test

```bash
mvn -pl LogisticRegression_MapReduce test
```

## Usage

```bash
hadoop jar LogisticRegression_MapReduce/target/logistic-regression-mr-1.0.0-SNAPSHOT.jar \
  Driver <numFeatures> <alpha> <iterations> <inputPath> <outputPath>
```

Uses numerically stable sigmoid evaluation, exact batch gradient aggregation across all splits, and index-based parameter loading so 10+ features preserve parameter order.
