# Market-Basket-Analysis_MapReduce

Counts frequent `k`-item combinations across transactions on Apache Hadoop MapReduce.

## Input Format

One comma-separated transaction per line (duplicate items within a single transaction are deduplicated):

```text
crackers,bread,banana
crackers,coke,butter,coffee
```

## Build & Test

```bash
mvn -pl Market-Basket-Analysis_MapReduce test
```

## Usage

```bash
hadoop jar Market-Basket-Analysis_MapReduce/target/market-basket-analysis-mr-1.0.0-SNAPSHOT.jar \
  MBA_Driver <inputPath> <outputPath> <groupNum> [minSupport=2]
```

Generates all `C(n, groupNum)` sorted item combinations per basket and uses an unfiltered `MBA_Combiner` so cross-split itemsets are never dropped before `MBA_Reducer` applies `minSupport`.
