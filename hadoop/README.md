# Smog-EWS Hadoop HDFS configuration

This folder contains the HDFS configuration and startup scripts for the
single-NameNode / single-DataNode Docker development cluster.

## Contents

- `core-site.xml` — sets the HDFS default filesystem to `hdfs://namenode:8020`.
- `hdfs-site.xml` — configures one-replica HDFS storage and persistent data paths.
- `scripts/start-namenode.sh` — formats the NameNode only when its persistent
  volume is empty, then starts the daemon.
- `scripts/start-datanode.sh` — starts the DataNode.
- `compose-hdfs.snippet.yaml` — Compose additions to merge into the project's
  existing `compose.yaml`; it is not a standalone Compose file.

## Important safety behavior

The NameNode startup script checks for `/data/name/current/VERSION`. It formats
only when that file is absent. Do not delete or recreate the HDFS named volumes
after storing project data unless you explicitly intend to destroy that data.

This is a single-node development configuration, not a secured production
cluster. It uses replication factor 1 and exposes the NameNode web interface
on `http://localhost:9870`.

## Installation

1. Extract this folder so its contents are in `C:\Smog-EWS\hadoop`.
2. Keep the existing `compose.yaml` unchanged until you are ready to merge the
   HDFS service definitions.
3. Open `compose-hdfs.snippet.yaml` and merge the two services under the
   existing top-level `services:` key.
4. Merge the two HDFS volumes under the existing top-level `volumes:` key.
   Do not create a second top-level `services:` or `volumes:` key.
5. Validate with `docker compose config` before starting anything.

## First start and verification

After the Compose changes are reviewed and validated:

```powershell
docker compose up -d namenode datanode
docker compose ps
docker compose logs --tail 100 namenode datanode
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -mkdir -p /smog-ews/cleaned
docker compose exec namenode hdfs dfs -ls /
```

NameNode UI: `http://localhost:9870`

## Spark integration (later step)

Spark must use the same Hadoop configuration and be able to resolve both
`namenode` and `datanode` on the Compose network. We will add the XML mounts
to the Spark service and change the Spark output path only after HDFS passes
its independent verification. Do not change the current Spark output/checkpoint
paths yet.
