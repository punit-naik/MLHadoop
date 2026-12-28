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

## Running in Eclipse with Apache HDT

The repository can be imported directly into Eclipse (with **M2E** and **Apache HDT**) using **File -> Import -> Maven -> Existing Maven Projects**.

### How local execution works (`hdt-local` Maven profile)

Parent [`pom.xml`](pom.xml) splits `hadoop-mapreduce-client-common` and `hadoop-mapreduce-client-jobclient` into two mutually exclusive profiles:

- `cli-test-deps` (active when `!m2e.version`): keeps both dependencies in `test` scope so CLI Maven builds stay unchanged and packaged JARs remain thin.
- `hdt-local` (active when `m2e.version` is set): promotes both dependencies to `runtime` scope inside Eclipse so `LocalClientProtocolProvider` (`LocalJobRunner`) is on the launch classpath when running drivers.

After importing or pulling `pom.xml` changes, run **Maven -> Update Project** (`Alt+F5`) on all projects so Eclipse picks up the `runtime` scope.

### Launch steps

1. Select the **project** in Package/Project Explorer (not an individual `.java` file).
2. Right-click -> **Run As -> Run on Hadoop** (or create a standard **Java Application** launch configuration).
3. Set the main class and program arguments from the [Sample Driver Commands](#sample-driver-commands) table below.

> **Known HDT / Eclipse quirks:**
>
> - **Select the project, not the `.java` file:** On Eclipse 4.42 with HDT `0.0.2.incubating`, invoking **Run on Hadoop** on a `.java` file can throw `ClassCastException: JavaNature cannot be cast to IJavaProject`. Triggering it on the project avoids this.
> - **Java 8 test compile markers in Eclipse:** Main JARs compile with `<maven.compiler.release>8</maven.compiler.release>` while tests use `<testRelease>11</testRelease>`. M2E ignores `<testRelease>`, so Eclipse flags Java 11 APIs (`List.of`, `Map.of`, `Files.writeString`) inside `test/` even though `src/` has zero errors. Run `mvn clean test` after Eclipse updates to recompile `target/test-classes` with `javac` 11.

All 14 projects (16 output assertions) have been verified directly in Eclipse using this `hdt-local` setup.

## Running with a Local Hadoop 2.x Tarball

Because the packaged JARs target **Java 8 bytecode**, they also run cleanly on a standalone Hadoop 2.10.2 tarball without Docker or a cluster daemon.

### JDK 8 requirement

Hadoop `2.10.2` fails on JDK 25 with `java.lang.UnsupportedOperationException: getSubject is not supported` (JEP 486 removed `Subject.getSubject()`). Point Hadoop at a **JDK 8** installation (e.g., Temurin 8) in `$HADOOP_HOME/etc/hadoop/hadoop-env.sh`:

```bash
export JAVA_HOME=/path/to/jdk8
```

### Running a JAR from the tarball

Build the JARs first with `mvn package -DskipTests`, then run any driver with `$HADOOP_HOME/bin/hadoop jar`:

```bash
# Example: LineIndexer (manifest defines Main-Class, so omit the class name)
/path/to/hadoop-2.10.2/bin/hadoop jar \
  LineIndexer/target/line-indexer-1.0.0-SNAPSHOT.jar \
  LineIndexer/input/data.txt /tmp/li_tmp /tmp/li_out true

# Example: MatrixMultiplication (no manifest Main-Class, so pass MatMulDriver)
/path/to/hadoop-2.10.2/bin/hadoop jar \
  MatrixMultiplication_MapReduce/target/matrix-multiplication-mr-1.0.0-SNAPSHOT.jar \
  MatMulDriver 3 3 2 MatrixMultiplication_MapReduce/input/1.txt /tmp/matmul_out
```

The same command can be saved as an Eclipse **External Tools** configuration (**Run -> External Tools -> External Tools Configurations -> Program**) pointing to `$HADOOP_HOME/bin/hadoop` if you prefer running Hadoop 2.10.2 inside the IDE. All 14 JARs have been verified with Hadoop `2.10.2` + Temurin JDK 8.

## Sample Driver Commands

Use these main classes and arguments for Eclipse/HDT runs or `hadoop jar` (replace `/tmp/out/...` as needed; K-Means expects initial centroids copied to its output directory first, e.g. `cp KMeansClustering_MapReduce/output/1.txt /tmp/out/kmeans`):

| Project | Main Class | Sample Arguments | Expected Output Check |
| --- | --- | --- | --- |
| `LineIndexer` | `com.lineindexer.LineIndexerDriver` | `LineIndexer/input/data.txt /tmp/tmp/li /tmp/out/li true` | `0\t1,1,1,1` and `2\t3,3,3,3` |
| `LUDecomposition` | `lud.naiveGaussian.lud_driver` | `LUDecomposition/input/test_input_4x4.txt /tmp/out/lu` | `L`: `1\t2.0,1.0,0.0,0.0`, `U`: `3\t0.0,0.0,0.0,1.0` |
| `lu_decomposition` | `lu_decomposition.naive_gausssian.lud_driver` | `LUDecomposition/input/test_input_4x4.txt /tmp/out/lu-legacy` | `lower`: `1\t2.0,1.0,0.0,0.0`, `upper`: `3\t0.0,0.0,0.0,1.0` |
| `LinearRegression_MapReduce` | `Driver` | `1 0.02 3 LinearRegression_MapReduce/input/linear.txt /tmp/out/linreg` | Contains `theta1` |
| `LogisticRegression_MapReduce` | `Driver` | `8 0.0001 2 LogisticRegression_MapReduce/input/diabetes.txt /tmp/out/logreg` | Contains `theta8` |
| `KMeansClustering_MapReduce` | `KMeansCentroidCalculationDriver_ClassificationDriver` | `3 2 KMeansClustering_MapReduce/input/1.txt /tmp/out/kmeans 3` | Contains `1.0,1.0` |
| `MatrixMultiplication_MapReduce` | `MatMulDriver` | `3 3 2 MatrixMultiplication_MapReduce/input/1.txt /tmp/out/matmul` | Contains `0,0,38.0` and `2,1,49.0` |
| `Market-Basket-Analysis_MapReduce` | `MBA_Driver` | `Market-Basket-Analysis_MapReduce/input/in.txt.txt /tmp/out/mba 2 2` | `bread,crackers\t5` |
| `Mutual-Friends_MapReduce` | `MF_Driver` | `Mutual-Friends_MapReduce/input/in.txt.txt /tmp/out/friends` | `100,200\t300,400\|2` |
| `Decision_Tree_ID3_MapReduce` | `DT_ID3_Driver` | `Decision_Tree_ID3_MapReduce/input/1.txt /tmp/out/id3` | `f1=Yes\tParty` |
| `KNN_MapReduce` | `Driver` | `KNN_MapReduce/input/input_to_be_classified.txt flower1 KNN_MapReduce/input/iris_training_data.txt /tmp/out/knn 3` | `flower1 belongs to the species of setosa` |
| `Naive_Bayes_Classifier_MapReduce` | `NBCDriver` | `Near,Yes,Yes Naive_Bayes_Classifier_MapReduce/input/1.txt /tmp/out/nbc` | Contains `Party` |
| `Recommendation_Collaborative_Filtering_MapReduce` | `RecDriver` | `Recommendation_Collaborative_Filtering_MapReduce/input/recommendation.txt /tmp/tmp/rec /tmp/out/rec` | `1\t10` |
| `Top_N_MapReduce` | `Top_N_Driver` | `2 Top_N_MapReduce/in /tmp/out/topn` | `Z,101` |

## License

Copyright 2023 [Punit Naik](https://github.com/punit-naik).

This program and the accompanying materials are made available under the terms of the Eclipse Public License 2.0 (`http://www.eclipse.org/legal/epl-2.0`).

This Source Code may also be made available under the following Secondary Licenses when the conditions for such availability set forth in the Eclipse Public License, v. 2.0 are satisfied: GNU General Public License as published by the Free Software Foundation, either version 2 of the License, or (at your option) any later version, with the GNU Classpath Exception (`https://www.gnu.org/software/classpath/license.html`).
