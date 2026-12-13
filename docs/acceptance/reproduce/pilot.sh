#!/bin/bash
set -eu
cd "$(dirname "$0")"
docker run --rm --network wiki-accept-1212 -u "$(id -u):$(id -g)" \
    -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1 \
    -e PYTHONPATH=/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    -v "$PWD/../../processing:/src/processing:ro" \
    -v "$PWD/../../serving:/src/serving:ro" \
    -v "$PWD/../../streaming:/src/streaming:ro" \
    -v "$PWD:/data" -w /data "$@"
