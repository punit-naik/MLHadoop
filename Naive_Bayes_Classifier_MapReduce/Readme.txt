# Naive_Bayes_Classifier_MapReduce

Categorical Naive Bayes classifier using **global sufficient statistics** and **Laplace (+1) smoothing** in log-probability space on Apache Hadoop MapReduce.

## Input Format

Comma-separated categorical feature values with the class label in the last column:

```text
Urgent,Yes,Yes,Party
Near,No,Yes,TV
```

## Build & Test

```bash
mvn -pl Naive_Bayes_Classifier_MapReduce test
```

## Usage

```bash
hadoop jar Naive_Bayes_Classifier_MapReduce/target/naive-bayes-classifier-mr-1.0.0-SNAPSHOT.jar \
  NBCDriver <commaSeparatedTestFeatures> <trainingPath> <outputPath>
```

Mappers aggregate partial counts per split; the reducer sums them globally and applies Laplace smoothing so unseen feature values never zero out or skip probabilities.
