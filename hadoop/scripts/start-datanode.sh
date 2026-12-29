#!/usr/bin/env bash
set -euo pipefail

mkdir -p /data/data
echo "Starting HDFS DataNode..."
exec hdfs datanode
