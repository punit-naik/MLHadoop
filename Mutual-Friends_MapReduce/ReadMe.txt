# Mutual-Friends_MapReduce

Computes pairwise mutual friends for connected users in an undirected social graph using Apache Hadoop MapReduce.

## Input Format

One user per line with space-separated friend IDs after a comma:

```text
100,200 300 400 500 600
200,100 300 400
```

## Build & Test

```bash
mvn -pl Mutual-Friends_MapReduce test
```

## Usage

```bash
hadoop jar Mutual-Friends_MapReduce/target/mutual-friends-mr-1.0.0-SNAPSHOT.jar \
  MF_Driver <inputPath> <outputPath>
```

Outputs `<userA,userB>\t<mutualFriendsCsv|count>` (or `null` when two friends share no mutual friends) across any number of input splits.
