# Naive_Bayes_Classifier_MapReduce

Categorical **Naive Bayes** classifier using **global sufficient statistics** and **Laplace (`+1`) smoothing** in log-probability space on Apache Hadoop MapReduce.

## Mathematical Overview

For a query vector `x = (x_1, ..., x_d)` and candidate class `c` out of `C` classes across `N` training rows:

```text
log P(c | x) proportional to
    log((count(c) + 1) / (N + C))
  + sum_{j=1..d} log((count(j, x_j, c) + 1) / (count(c) + V_j))
```

where `V_j` is the number of distinct values observed for feature `j` (including the query value `x_j` for consistent smoothing).

Computing in log space avoids floating-point underflow, and Laplace smoothing prevents unseen feature values from either being skipped or zeroing out an entire class posterior.

## How MapReduce Executes It

1. **Mapper (`NBCMap`)** — Accumulates per-split statistics without making a local classification decision:
   - `TOTAL\t<rowCount>`
   - `CLASS\t<label>\t<count>`
   - `FEAT\t<featureIndex>\t<label>\t<count>` (when training value matches the query value)
   - `VOCAB\t<featureIndex>\t<value>` (distinct feature values for `V_j`)
2. **Reducer (`NBCReduce`)** — Sums all sufficient statistics globally across splits, computes Laplace-smoothed log posterior scores for every class, and emits the winning class label.

## Input and Output Format

- **Training file:** Comma-separated categorical feature values with the class label in the last column:

```text
Urgent,Yes,Yes,Party
Urgent,No,Yes,Study
Near,Yes,Yes,Party
```

- **Output:** Single predicted class label:

```text
Party
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `testFeatures` | Comma-separated query feature values (without the class label) |
| 2 | `trainingPath` | HDFS path to the CSV training dataset |
| 3 | `outputPath` | HDFS output directory |

## Scaling Notes for Large Datasets

- **In-mapper aggregation:** `NBCMap` emits only per-split summary counts (`TOTAL`, `CLASS`, `FEAT`, `VOCAB`) in `cleanup()` rather than one record per training row, dramatically shrinking shuffle volume.
- **Numerical stability:** Summing log-probabilities prevents floating-point underflow when multiplying many feature likelihoods.

## Build, Test, and Run

```bash
mvn -pl Naive_Bayes_Classifier_MapReduce test
mvn -pl Naive_Bayes_Classifier_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar Naive_Bayes_Classifier_MapReduce/target/naive-bayes-classifier-mr-1.0.0-SNAPSHOT.jar \
  NBCDriver "Near,Yes,Yes" /input/training.csv /output/nbc
```
