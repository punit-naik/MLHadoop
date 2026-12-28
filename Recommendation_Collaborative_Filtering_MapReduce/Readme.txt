# Recommendation_Collaborative_Filtering_MapReduce

Two-stage item-based collaborative filtering recommender using item-item co-occurrence matrices on Apache Hadoop MapReduce.

## Input Format

Comma-separated `<userId>,<itemId>,<rating>` records:

```text
1,101,5.0
1,102,3.0
2,101,2.0
```

## Build & Test

```bash
mvn -pl Recommendation_Collaborative_Filtering_MapReduce test
```

## Usage

```bash
hadoop jar Recommendation_Collaborative_Filtering_MapReduce/target/recommendation-cf-mr-1.0.0-SNAPSHOT.jar \
  RecDriver <inputPath> <midOutputPath> <finalOutputPath>
```

The legacy 4-argument form (`<unusedMetaDir> <inputPath> <midOutputPath> <finalOutputPath>`) is also accepted. Job 1 computes global item-item co-occurrences and predicted scores for unrated items (without shared-file races or `FileSystem.close()` bugs), and Job 2 outputs each user's highest-scoring recommendation as `<userId>\t<itemId>,<score>`.
