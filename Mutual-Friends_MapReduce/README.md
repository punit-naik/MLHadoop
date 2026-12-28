# Mutual-Friends_MapReduce

Computes pairwise **mutual friends** for every connected pair of users in an undirected social graph using Apache Hadoop MapReduce.

## How MapReduce Executes It

To work across any number of input splits without requiring both users to live in the same split, each edge emits the sender's friend list under a **canonical ordered pair key** `(min(u, v), max(u, v))`:

1. **Mapper (`MF_Mapper`)** — Parses `<user>,<friend1> <friend2> ...`, sorts the friend list numerically (falling back to lexicographic order for non-numeric IDs), and emits `<pairKey>\t<sortedFriendListCsv>` for each friend.
2. **Reducer (`MF_Reducer`)** — Receives the two friend lists emitted for `(u, v)`, computes their set intersection non-destructively using `TreeSet.retainAll()`, and writes:
   - `<userA,userB>\t<mutualFriendsCsv>|<count>` when mutual friends exist
   - `<userA,userB>\tnull` when the intersection is empty (or only one side of the edge appeared)

No combiner is configured because the reducer output format (`friends|count` or `null`) is not associative with the mapper output format.

## Input and Output Format

- **Input:** One user adjacency record per line:

```text
100,200 300 400 500 600
200,100 300 400
300,100 200 400 500
```

- **Output:** Tab-separated canonical user pair and mutual friends with count:

```text
100,200	300,400|2
100,300	200,400,500|3
100,600	null
```

## CLI Arguments

| Position | Argument | Description |
| --- | --- | --- |
| 1 | `inputPath` | HDFS path to adjacency list file or directory |
| 2 | `outputPath` | HDFS output directory |

## Scaling Notes for Large Graphs

- **Cross-split correctness:** Emitting under canonical pair keys `(min(u,v), max(u,v))` ensures both endpoints meet at the same reducer regardless of input split boundaries.
- **Non-destructive intersection:** Each reducer creates a fresh `TreeSet` intersection so friend lists are never mutated in place.

## Build, Test, and Run

```bash
mvn -pl Mutual-Friends_MapReduce test
mvn -pl Mutual-Friends_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar Mutual-Friends_MapReduce/target/mutual-friends-mr-1.0.0-SNAPSHOT.jar \
  MF_Driver /input/friends.txt /output/mutual-friends
```
