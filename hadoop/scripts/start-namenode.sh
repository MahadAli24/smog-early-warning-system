#!/usr/bin/env bash
set -euo pipefail

NAME_DIR="/data/name"
mkdir -p "${NAME_DIR}"

# Format only on first startup. Never reformat an existing NameNode volume.
if [[ ! -f "${NAME_DIR}/current/VERSION" ]]; then
    echo "First startup: formatting the HDFS NameNode namespace..."
    hdfs namenode -format -nonInteractive
else
    echo "Existing NameNode metadata found; keeping it unchanged."
fi

echo "Starting HDFS NameNode..."
exec hdfs namenode
