# Multi-Node Hadoop Cluster (Docker)

Runs a real **7-container multi-node Apache Hadoop cluster** based on the [big-data-europe/docker-hadoop](https://github.com/big-data-europe/docker-hadoop) images, so you can test every `MLHadoop` job on HDFS and YARN alongside Eclipse and HDT.

## Cluster Topology

```text
                       ┌──────────────────────────┐
                       │  namenode (9870 / 9000)  │
                       │  /workspace (ro)         │
                       └───────┬──────────┬───────┘
                               │          │
                   ┌───────────▼──┐    ┌──▼───────────┐
                   │  datanode1   │    │  datanode2   │
                   └──────────────┘    └──────────────┘

                       ┌──────────────────────────┐
                       │ resourcemanager          │
                       │ (8088 / 8032)            │
                       │ /workspace (ro)          │
                       └───────┬──────────┬───────┘
                               │          │
                   ┌───────────▼──┐    ┌──▼───────────┐
                   │ nodemanager1 │    │ nodemanager2 │
                   └──────────────┘    └──────────────┘

                       ┌──────────────────────────┐
                       │ historyserver            │
                       │ (8188 / 19888)           │
                       └──────────────────────────┘
```

- **HDFS replication:** `dfs.replication=2` across `datanode1` and `datanode2`.
- **YARN compute:** 2 `NodeManager` containers (`2048 MB`, `2 vCores` each) with `mapreduce_shuffle`.
- **Shared workspace mount:** The repository root is mounted read-only at `/workspace` inside `namenode` and `resourcemanager` so packaged JARs and `input/` files are immediately available.

## Quick Start

1. Build all project JARs (compiled to **Java 8** bytecode so they run on both `bde2020` Java 8 containers and JDK 11/17/21/25):

```bash
mvn package -DskipTests
```

2. Start the cluster and wait until 2 DataNodes and 2 NodeManagers are ready:

```bash
./docker/scripts/cluster.sh up
```

3. Run the end-to-end multi-node YARN smoke tests (runs 10 `MLHadoop` jobs on HDFS + YARN and verifies outputs):

```bash
./docker/scripts/smoke-test.sh
```

4. Stop the cluster (preserves HDFS volumes) or reset completely:

```bash
./docker/scripts/cluster.sh down
./docker/scripts/cluster.sh reset
```

## Web UIs and Endpoints

| Service | URL / Address |
| --- | --- |
| HDFS NameNode UI | [NameNode UI](http://localhost:9870) (`9870`) |
| YARN ResourceManager UI | [ResourceManager UI](http://localhost:8088) (`8088`) |
| YARN Timeline Server UI | [Timeline Server UI](http://localhost:8188) (`8188`) |
| MapReduce JobHistory UI | [JobHistory UI](http://localhost:19888) (`19888`) |
| HDFS RPC (`fs.defaultFS`) | `hdfs://localhost:9000` |
| YARN ResourceManager RPC | `localhost:8032` |

## Running Any Job Manually

Use the helper script from the repository root:

```bash
./docker/scripts/run-job.sh \
  LineIndexer/target/line-indexer-1.0.0-SNAPSHOT.jar \
  com.lineindexer.LineIndexerDriver \
  /mlhadoop/input/data.txt /mlhadoop/tmp/lineindexer /mlhadoop/output/lineindexer true
```

Upload inputs or inspect outputs via `docker compose`:

```bash
docker compose -f docker/docker-compose.yml exec namenode hdfs dfs -put /workspace/LineIndexer/input/data.txt /mlhadoop/input/
docker compose -f docker/docker-compose.yml exec namenode hdfs dfs -cat /mlhadoop/output/lineindexer/part-r-00000
```

## Cluster Lifecycle Commands

| Command | Description |
| --- | --- |
| `./docker/scripts/cluster.sh up [timeoutSec]` | Start all 7 containers and wait for 2 DataNodes + 2 NodeManagers |
| `./docker/scripts/cluster.sh status` | Show container status, HDFS DataNode report, and active NodeManagers |
| `./docker/scripts/cluster.sh wait [timeoutSec]` | Wait until HDFS and YARN report ready |
| `./docker/scripts/cluster.sh urls` | Print Web UI and RPC endpoints |
| `./docker/scripts/cluster.sh logs [service]` | Tail container logs |
| `./docker/scripts/cluster.sh down` | Stop containers (keeps HDFS data volumes) |
| `./docker/scripts/cluster.sh reset` | Stop containers and delete HDFS volumes |

## Using Alongside Eclipse and HDT

This Docker cluster is designed to coexist cleanly with Eclipse IDE and Maven:

1. **Fast inner loop (Eclipse / Maven `LocalJobRunner`):** Run JUnit tests directly in Eclipse or via `mvn test` against Hadoop `3.4.3`.
2. **Real cluster verification (Docker):** Run `mvn package -DskipTests` and submit JARs to the multi-node YARN cluster with `./docker/scripts/run-job.sh` or `./docker/scripts/smoke-test.sh`.
3. **HDT (`0.0.2.incubating`) compatibility:**
   - The cluster exposes HDFS RPC on `localhost:9000` and WebHDFS on `http://localhost:9870` (`dfs.permissions.enabled=false`) for browsing HDFS files.
   - Note that Apache HDT `0.0.2.incubating` was originally written for Hadoop 1.x / early 2.x JobTracker protocols, while Hadoop 3.x uses YARN (`localhost:8032`). For submitting jobs on Hadoop 3.x, prefer `./docker/scripts/run-job.sh` or an Eclipse External Tool / Maven run configuration invoking `run-job.sh`.

## Customizing the Hadoop Image Tag

Copy `docker/.env.example` to `docker/.env` and override `BDE_HADOOP_TAG` (and `HADOOP_HOME_IN_CONTAINER` in `hadoop.env` if the Hadoop path differs):

```bash
cp docker/.env.example docker/.env
```
