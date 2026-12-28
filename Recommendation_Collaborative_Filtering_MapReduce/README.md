# Recommendation_Collaborative_Filtering_MapReduce

Two-stage **item-based collaborative filtering** recommender using an item-item co-occurrence matrix on Apache Hadoop MapReduce.

## Mathematical Overview

1. **Item-Item Co-occurrence Matrix (`C`)** — Entry `C[i][j]` counts how many users rated both item `i` and item `j` (diagonal `C[i][i]` counts how many users rated item `i`).
2. **Predicted Preference Score** — For every user `u` and unrated item `i`:

   ```text
   score(u, i) = sum_{j rated by u} C[i][j] * R[u][j]
   ```

3. **Top Recommendation** — Recommends the unrated item `i` with the highest predicted `score(u, i)` for each user (ties broken by smallest numeric `itemId`).

## Architecture and Pipeline

- **Job 1 (`RecMap` / `RecReduce`) — Co-occurrence and Scoring**
  - `RecMap` forwards all non-empty `<userId>,<itemId>,<rating>` records to the single reducer.
  - `RecReduce` builds the symmetric co-occurrence matrix via `get_co_oc_mat.buildNested(...)` (order-independent and numerically sorted) and emits `<itemId>,<userId>;<score>` for every unrated `(user, item)` pair.
- **Job 2 (`FinalMap` / `FinalReduce`) — Top Item Selection**
  - `FinalMap` keeps the highest-scoring item per user within its split (comparing `score`, breaking ties by smaller numeric `itemId`).
  - `FinalReduce` selects the global best recommendation per user and outputs `<userId>\t<itemId>,<score>`.

## Input and Output Format

- **Input:** Comma-separated `<userId>,<itemId>,<rating>` triples:

```text
1,101,5.0
1,102,3.0
1,103,2.5
2,101,2.0
2,102,2.5
2,103,5.0
2,104,2.0
```

- **Job 1 Output (`midOutputPath`):**

```text
104,1;...
105,1;...
```

- **Job 2 Output (`finalOutputPath`):** Tab-separated user ID and top recommended `itemId,score`:

```text
1 104,16.5
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `inputPath` | HDFS path to `<userId>,<itemId>,<rating>` CSV |
| 2 | `midOutputPath` | Intermediate output directory between Job 1 and Job 2 |
| 3 | `finalOutputPath` | Final recommendation output directory |

For backward compatibility, the legacy 4-argument form (`<unusedMetaDir> <inputPath> <midOutputPath> <finalOutputPath>`) is also accepted.

## Scaling Notes for Large Catalogs

- **No shared-file races:** Unlike the original `n.txt` side-channel file, Job 1 computes co-occurrences purely through standard MapReduce shuffle without calling `FileSystem.close()`.
- **Order-independent matrix construction:** `get_co_oc_mat.buildNested` groups ratings by user and orders IDs numerically.

## Build, Test, and Run

```bash
mvn -pl Recommendation_Collaborative_Filtering_MapReduce test
mvn -pl Recommendation_Collaborative_Filtering_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar Recommendation_Collaborative_Filtering_MapReduce/target/recommendation-cf-mr-1.0.0-SNAPSHOT.jar \
  RecDriver /input/recommendation.txt /output/rec-mid /output/rec-final
```
