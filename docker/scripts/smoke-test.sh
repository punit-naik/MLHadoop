#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$(cd -- "$SCRIPT_DIR/.." && pwd)/docker-compose.yml"
RUN_JOB="$SCRIPT_DIR/run-job.sh"

hdfs() {
  docker compose -f "$COMPOSE_FILE" exec -T namenode hdfs dfs "$@"
}

assert_contains() {
  local label="$1"
  local hdfs_path="$2"
  local expected="$3"
  local actual
  actual="$(hdfs -cat "$hdfs_path")"
  if [[ "$actual" != *"$expected"* ]]; then
    echo "FAIL [$label]: expected output at $hdfs_path to contain '$expected'" >&2
    echo "Actual output:" >&2
    echo "$actual" >&2
    exit 1
  fi
  echo "PASS [$label]"
}

echo "=== Preparing HDFS smoke-test inputs ==="
hdfs -rm -r -f /mlhadoop/smoke >/dev/null 2>&1 || true
hdfs -mkdir -p /mlhadoop/smoke/in /mlhadoop/smoke/tmp /mlhadoop/smoke/out

hdfs -put -f /workspace/LineIndexer/input/data.txt /mlhadoop/smoke/in/lineindexer.txt
hdfs -put -f /workspace/LUDecomposition/input/test_input_4x4.txt /mlhadoop/smoke/in/matrix4x4.txt
hdfs -put -f /workspace/LinearRegression_MapReduce/input/linear.txt /mlhadoop/smoke/in/linear.txt
hdfs -put -f /workspace/LogisticRegression_MapReduce/input/diabetes.txt /mlhadoop/smoke/in/diabetes.txt
hdfs -put -f /workspace/KMeansClustering_MapReduce/input/1.txt /mlhadoop/smoke/in/kmeans_points.txt
hdfs -put -f /workspace/KMeansClustering_MapReduce/output/1.txt /mlhadoop/smoke/out/kmeans
hdfs -put -f /workspace/MatrixMultiplication_MapReduce/input/1.txt /mlhadoop/smoke/in/matmul.txt
hdfs -put -f /workspace/Market-Basket-Analysis_MapReduce/input/in.txt.txt /mlhadoop/smoke/in/mba.txt
hdfs -put -f /workspace/Mutual-Friends_MapReduce/input/in.txt.txt /mlhadoop/smoke/in/friends.txt
hdfs -put -f /workspace/Decision_Tree_ID3_MapReduce/input/1.txt /mlhadoop/smoke/in/id3.txt
hdfs -put -f /workspace/KNN_MapReduce/input/input_to_be_classified.txt /mlhadoop/smoke/in/knn_query.txt
hdfs -put -f /workspace/KNN_MapReduce/input/iris_training_data.txt /mlhadoop/smoke/in/knn_train.txt
hdfs -put -f /workspace/Naive_Bayes_Classifier_MapReduce/input/1.txt /mlhadoop/smoke/in/nbc.txt
hdfs -put -f /workspace/Recommendation_Collaborative_Filtering_MapReduce/input/recommendation.txt /mlhadoop/smoke/in/rec.txt
hdfs -put -f /workspace/Top_N_MapReduce/in /mlhadoop/smoke/in/topn

echo "=== 1. LineIndexer (non-data.txt filename on YARN) ==="
"$RUN_JOB" LineIndexer/target/line-indexer-1.0.0-SNAPSHOT.jar \
  com.lineindexer.LineIndexerDriver \
  /mlhadoop/smoke/in/lineindexer.txt /mlhadoop/smoke/tmp/lineindexer /mlhadoop/smoke/out/lineindexer true
assert_contains "LineIndexer" "/mlhadoop/smoke/out/lineindexer/part-r-00000" $'0\t1,1,1,1'
assert_contains "LineIndexer" "/mlhadoop/smoke/out/lineindexer/part-r-00000" $'2\t3,3,3,3'

echo "=== 2. LUDecomposition ==="
"$RUN_JOB" LUDecomposition/target/lu-decomposition-1.0.0-SNAPSHOT.jar \
  lud.naiveGaussian.lud_driver \
  /mlhadoop/smoke/in/matrix4x4.txt /mlhadoop/smoke/out/lu
assert_contains "LUDecomposition L" "/mlhadoop/smoke/out/lu/LU_Components/L/part-r-00000" $'1\t2.0,1.0,0.0,0.0'
assert_contains "LUDecomposition U" "/mlhadoop/smoke/out/lu/LU_Components/U/part-r-00000" $'3\t0.0,0.0,0.0,1.0'

echo "=== 3. lu_decomposition (legacy) ==="
"$RUN_JOB" lu_decomposition/target/lu-decomposition-legacy-1.0.0-SNAPSHOT.jar \
  lu_decomposition.naive_gausssian.lud_driver \
  /mlhadoop/smoke/in/matrix4x4.txt /mlhadoop/smoke/out/lu-legacy
assert_contains "lu_decomposition L" "/mlhadoop/smoke/out/lu-legacy-merged/lower/part-r-00000" $'1\t2.0,1.0,0.0,0.0'
assert_contains "lu_decomposition U" "/mlhadoop/smoke/out/lu-legacy-merged/upper/part-r-00000" $'3\t0.0,0.0,0.0,1.0'

echo "=== 4. LinearRegression_MapReduce ==="
"$RUN_JOB" LinearRegression_MapReduce/target/linear-regression-mr-1.0.0-SNAPSHOT.jar \
  Driver 1 0.02 3 /mlhadoop/smoke/in/linear.txt /mlhadoop/smoke/out/linreg
assert_contains "LinearRegression" "/mlhadoop/smoke/out/linreg/part-r-00000" "theta1"

echo "=== 5. LogisticRegression_MapReduce ==="
"$RUN_JOB" LogisticRegression_MapReduce/target/logistic-regression-mr-1.0.0-SNAPSHOT.jar \
  Driver 8 0.0001 2 /mlhadoop/smoke/in/diabetes.txt /mlhadoop/smoke/out/logreg
assert_contains "LogisticRegression" "/mlhadoop/smoke/out/logreg/part-r-00000" "theta8"

echo "=== 6. KMeansClustering_MapReduce ==="
"$RUN_JOB" KMeansClustering_MapReduce/target/kmeans-clustering-mr-1.0.0-SNAPSHOT.jar \
  KMeansCentroidCalculationDriver_ClassificationDriver \
  3 2 /mlhadoop/smoke/in/kmeans_points.txt /mlhadoop/smoke/out/kmeans 3
assert_contains "KMeans" "/mlhadoop/smoke/out/kmeans/part-r-00000" "1.0,1.0"

echo "=== 7. MatrixMultiplication_MapReduce ==="
"$RUN_JOB" MatrixMultiplication_MapReduce/target/matrix-multiplication-mr-1.0.0-SNAPSHOT.jar \
  MatMulDriver 3 3 2 /mlhadoop/smoke/in/matmul.txt /mlhadoop/smoke/out/matmul
assert_contains "MatrixMultiplication" "/mlhadoop/smoke/out/matmul/part-r-00000" "0,0,38.0"
assert_contains "MatrixMultiplication" "/mlhadoop/smoke/out/matmul/part-r-00000" "2,1,49.0"

echo "=== 8. Market-Basket-Analysis_MapReduce ==="
"$RUN_JOB" Market-Basket-Analysis_MapReduce/target/market-basket-analysis-mr-1.0.0-SNAPSHOT.jar \
  MBA_Driver /mlhadoop/smoke/in/mba.txt /mlhadoop/smoke/out/mba 2 2
assert_contains "MBA" "/mlhadoop/smoke/out/mba/part-r-00000" $'bread,crackers\t5'

echo "=== 9. Mutual-Friends_MapReduce ==="
"$RUN_JOB" Mutual-Friends_MapReduce/target/mutual-friends-mr-1.0.0-SNAPSHOT.jar \
  MF_Driver /mlhadoop/smoke/in/friends.txt /mlhadoop/smoke/out/friends
assert_contains "MutualFriends" "/mlhadoop/smoke/out/friends/part-r-00000" $'100,200\t300,400|2'

echo "=== 10. Decision_Tree_ID3_MapReduce ==="
"$RUN_JOB" Decision_Tree_ID3_MapReduce/target/decision-tree-id3-mr-1.0.0-SNAPSHOT.jar \
  DT_ID3_Driver /mlhadoop/smoke/in/id3.txt /mlhadoop/smoke/out/id3
assert_contains "ID3" "/mlhadoop/smoke/out/id3/part-r-00000" $'f1=Yes\tParty'

echo "=== 11. KNN_MapReduce ==="
"$RUN_JOB" KNN_MapReduce/target/knn-mr-1.0.0-SNAPSHOT.jar \
  Driver /mlhadoop/smoke/in/knn_query.txt flower1 /mlhadoop/smoke/in/knn_train.txt /mlhadoop/smoke/out/knn 3
assert_contains "KNN" "/mlhadoop/smoke/out/knn/part-r-00000" "flower1 belongs to the species of setosa"

echo "=== 12. Naive_Bayes_Classifier_MapReduce ==="
"$RUN_JOB" Naive_Bayes_Classifier_MapReduce/target/naive-bayes-classifier-mr-1.0.0-SNAPSHOT.jar \
  NBCDriver "Near,Yes,Yes" /mlhadoop/smoke/in/nbc.txt /mlhadoop/smoke/out/nbc
assert_contains "NaiveBayes" "/mlhadoop/smoke/out/nbc/part-r-00000" "Party"

echo "=== 13. Recommendation_Collaborative_Filtering_MapReduce ==="
"$RUN_JOB" Recommendation_Collaborative_Filtering_MapReduce/target/recommendation-cf-mr-1.0.0-SNAPSHOT.jar \
  RecDriver /mlhadoop/smoke/in/rec.txt /mlhadoop/smoke/tmp/rec-mid /mlhadoop/smoke/out/rec-final
assert_contains "Recommendation" "/mlhadoop/smoke/out/rec-final/part-r-00000" $'1\t10'

echo "=== 14. Top_N_MapReduce ==="
"$RUN_JOB" Top_N_MapReduce/target/top-n-mr-1.0.0-SNAPSHOT.jar \
  Top_N_Driver 2 /mlhadoop/smoke/in/topn /mlhadoop/smoke/out/topn
assert_contains "TopN" "/mlhadoop/smoke/out/topn/part-r-00000" "Z,101"

echo "=== ALL 14 LIVE MULTI-NODE YARN SMOKE TESTS PASSED ==="
