# Market-Basket-Analysis_MapReduce

Frequent `k`-itemset counter for Market Basket Analysis implemented on Apache Hadoop MapReduce.

## How It Works

For each transaction line containing `n` items, the algorithm finds every unique sorted combination of size `k = groupNum` (all `C(n, k)` subsets, not only adjacent pairs) and counts how many transactions contain that combination globally.

1. **Mapper (`MBA_Mapper`)** — Trims items, deduplicates them within the transaction via a `TreeSet` (guaranteeing canonical alphabetical order), and recursively emits `<item_1,...,item_k>\t1` for all `C(n, k)` combinations.
2. **Combiner (`MBA_Combiner`)** — Sums partial counts unconditionally without applying any support threshold. This is critical: filtering inside the combiner would drop cross-split itemsets whose local count is `1`.
3. **Reducer (`MBA_Reducer`)** — Sums counts globally and emits itemsets whose total support satisfies `sum >= minSupport`.

## Input and Output Format

- **Input:** One comma-separated transaction per line:

```text
crackers,bread,banana
crackers,coke,butter,coffee
crackers,bread
```

- **Output:** Tab-separated canonical itemset and global support count:

```text
bread,crackers 5
butter,coke 3
coffee,crackers 2
```

## CLI Arguments

| Position | Argument | Required | Description |
| --- | --- | --- | --- |
| 1 | `inputPath` | Yes | HDFS path to transactions file or directory |
| 2 | `outputPath` | Yes | HDFS output directory |
| 3 | `groupNum` | Yes | Itemset size `k` (e.g., `2` for pairs, `3` for triples) |
| 4 | `minSupport` | No | Minimum global count required to emit (default: `2`) |

## Scaling Notes for Large Transactions

- **Combiner safety:** `MBA_Combiner` aggregates counts unconditionally so infrequent local itemsets are never prematurely discarded before global support filtering in `MBA_Reducer`.
- **Combination growth:** Each basket of `n` unique items emits `C(n, k)` pairs/tuples; consider pruning rare singleton items first on very wide baskets.

## Build, Test, and Run

```bash
mvn -pl Market-Basket-Analysis_MapReduce test
mvn -pl Market-Basket-Analysis_MapReduce package
```

Submit to Hadoop:

```bash
hadoop jar Market-Basket-Analysis_MapReduce/target/market-basket-analysis-mr-1.0.0-SNAPSHOT.jar \
  MBA_Driver /input/baskets.txt /output/mba 2 2
```
