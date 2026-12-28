# MLHadoop

Machine learning, graph, mining, and data-processing algorithms implemented from scratch using **Apache Hadoop MapReduce** (Java).

## Projects

| Project | Category | Description |
| --- | --- | --- |
| [`LineIndexer`](LineIndexer/README.md) | Utility | Distributed `zipWithIndex()` assigning zero-based global line numbers across files and splits |
| [`LUDecomposition`](LUDecomposition/README.md) | Linear Algebra | Matrix LU decomposition (`A = L * U`) via naive Gaussian elimination |
| [`lu_decomposition`](lu_decomposition/README.md) | Linear Algebra | Legacy multi-job LU decomposition (deprecated in favor of `LUDecomposition`) |
| [`MatrixMultiplication_MapReduce`](MatrixMultiplication_MapReduce/README.md) | Linear Algebra | Matrix multiplication `C = A (m x n) * B (n x p)` |
| [`LinearRegression_MapReduce`](LinearRegression_MapReduce/README.md) | Regression | Iterative exact batch gradient descent linear regression |
| [`LogisticRegression_MapReduce`](LogisticRegression_MapReduce/README.md) | Classification | Iterative exact batch gradient descent logistic regression |
| [`KMeansClustering_MapReduce`](KMeansClustering_MapReduce/README.md) | Clustering | Arbitrary-dimensional K-Means clustering with weighted combiners and Euclidean convergence |
| [`Decision_Tree_ID3_MapReduce`](Decision_Tree_ID3_MapReduce/README.md) | Classification | Stateless global ID3 decision tree using Shannon entropy and information gain |
| [`KNN_MapReduce`](KNN_MapReduce/README.md) | Classification | Distributed K-Nearest Neighbors with global top-`k` merging and tie-breaking |
| [`Naive_Bayes_Classifier_MapReduce`](Naive_Bayes_Classifier_MapReduce/README.md) | Classification | Global categorical Naive Bayes with Laplace (`+1`) smoothing in log-probability space |
| [`Market-Basket-Analysis_MapReduce`](Market-Basket-Analysis_MapReduce/README.md) | Data Mining | Frequent `k`-itemset counting generating all `C(n, k)` combinations per basket |
| [`Mutual-Friends_MapReduce`](Mutual-Friends_MapReduce/README.md) | Graph | Distributed pairwise mutual friends calculation across splits |
| [`Recommendation_Collaborative_Filtering_MapReduce`](Recommendation_Collaborative_Filtering_MapReduce/README.md) | RecSys | Two-stage item-based collaborative filtering using co-occurrence matrices |
| [`Top_N_MapReduce`](Top_N_MapReduce/README.md) | Utility | Exact global top-`N` items by summed integer count |

## Build and Test

The repository uses a Maven multi-module build targeting **Java 8+** bytecode for packaged JARs (and Java 11+ for tests) with **Apache Hadoop 3.4.3** (compatible with modern JVMs including JDK 25 via `HADOOP-19212`, as well as Java 8 Docker Hadoop containers).

```bash
# Run all tests across all 14 modules
mvn test

# Run tests for a single module
mvn -pl LineIndexer test

# Package all JARs
mvn package -DskipTests
```

Each module keeps its original `src/` layout alongside `test/` JUnit integration tests that execute against Hadoop's `LocalJobRunner` (including multi-split scenarios).

## Multi-Node Hadoop Cluster (Docker)

To run and verify jobs on a real multi-node HDFS + YARN cluster (NameNode, 2 DataNodes, ResourceManager, 2 NodeManagers, HistoryServer) using [big-data-europe/docker-hadoop](https://github.com/big-data-europe/docker-hadoop) images, see [`docker/README.md`](docker/README.md):

```bash
mvn package -DskipTests
./docker/scripts/cluster.sh up
./docker/scripts/smoke-test.sh
```

## License

Copyright 2023 [Punit Naik](https://github.com/punit-naik).

This program and the accompanying materials are made available under the terms of the Eclipse Public License 2.0 (`http://www.eclipse.org/legal/epl-2.0`).

This Source Code may also be made available under the following Secondary Licenses when the conditions for such availability set forth in the Eclipse Public License, v. 2.0 are satisfied: GNU General Public License as published by the Free Software Foundation, either version 2 of the License, or (at your option) any later version, with the GNU Classpath Exception (`https://www.gnu.org/software/classpath/license.html`).
