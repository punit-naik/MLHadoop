# Decision_Tree_ID3_MapReduce

ID3 decision tree builder implemented on Apache Hadoop MapReduce using Shannon entropy and information gain.

## Input Format

Comma-separated categorical feature values with the class label in the last column:

```text
Urgent,Yes,Yes,Party
Near,No,Yes,TV
```

## Build & Test

```bash
mvn -pl Decision_Tree_ID3_MapReduce test
```

## Usage

```bash
hadoop jar Decision_Tree_ID3_MapReduce/target/decision-tree-id3-mr-1.0.0-SNAPSHOT.jar \
  DT_ID3_Driver <inputPath> <outputPath>
```

Outputs deterministic decision rules of the form `<conditionPath>\t<classLabel>` (e.g., `f1=Yes\tParty`).
