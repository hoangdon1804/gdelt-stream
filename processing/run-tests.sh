#!/usr/bin/env bash
# Run processing unit tests inside the Spark image.
set -euo pipefail
cd "$(dirname "$0")"
docker run --rm -v "$PWD/tests:/opt/gdelt/tests:ro" --entrypoint bash gdelt-spark:0.1.0 -c \
  'export PYTHONPATH=/opt/gdelt/jobs:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip); python3 -m unittest discover -s /opt/gdelt/tests -v'
