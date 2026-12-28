# Decision_Tree_ID3_MapReduce

Stateless global **ID3 decision tree** builder implemented on Apache Hadoop MapReduce using Shannon entropy and information gain.

## Algorithm Overview

ID3 builds a decision tree top-down by repeatedly selecting the unused categorical feature that maximizes **information gain**:

```text
H(S)    = -sum_{c} p_c * log2(p_c)
IG(S,A) = H(S) - sum_{v in Values(A)} (|S_v| / |S|) * H(S_v)
```

Recursion stops at a leaf when any of the following holds:

- All remaining rows belong to the same class label (pure node).
- No unused features remain (assigns the majority class label).
- No feature produces positive information gain (assigns the majority class label).

## How MapReduce Executes It

1. **Mapper (`DT_ID3_Map`)** — Emits every non-empty training row under a single key `TREE` so the tree is constructed globally rather than independently per split.
2. **Reducer (`DT_ID3_Reduce`)** — Collects all rows, invokes the stateless `BuildTree.build(rows)` builder, and outputs deterministic rule paths sorted via `TreeMap`.
3. **Prediction (`BuildTree.predict`)** — Evaluates a feature vector against the generated rule map.

## Input and Output Format

- **Input:** Comma-separated categorical feature values with the target class label in the last column:

```text
Urgent,Yes,Yes,Party
Urgent,No,Yes,Study
Near,Yes,Yes,Party
```

- **Output:** Tab-separated condition path and predicted class label (`ALL` for single-node/pure/majority trees):

```text
f1=No & f0=Near & f2=No	Study
f1=No & f0=Near & f2=Yes	TV
f1=Yes	Party
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `inputPath` | HDFS path to CSV training dataset |
| 2 | `outputPath` | HDFS output directory for decision rules |

## Build, Test, and Run

```bash
mvn -pl Decision_Tree_ID3_MapReduce test
mvn -pl Decision_Tree_ID3_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar Decision_Tree_ID3_MapReduce/target/decision-tree-id3-mr-1.0.0-SNAPSHOT.jar \
  DT_ID3_Driver /input/training.csv /output/id3
```

## Scaling Notes

- **Memory bound:** Because `DT_ID3_Reduce` gathers all training rows under one key to build the exact global tree, memory scales as `O(totalRows)`. For very large datasets (millions+ rows), switch to iterative breadth-first node splitting (one MapReduce job per tree level).
- **Stateless recursion:** `BuildTree` holds no static mutable state, making it safe under JVM reuse and repeated calls.

## Notes

- `BuildTree` holds no static mutable state, so repeated invocations in the same JVM never leak state across runs.
- Because the entire dataset is gathered in a single reducer, this design is best suited to moderate-sized categorical datasets; very large datasets typically partition node-splitting across iterative MapReduce jobs.
