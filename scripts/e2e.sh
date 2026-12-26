#!/bin/bash
# The loader in Elasticsearch's own images, each version beside the others:
#   bash scripts/e2e.sh [<elasticsearch version>...]
set -euo pipefail

python="${PYTHON_IMAGE:-python:3.14-slim}"
versions=("$@")
[ "${#versions[@]}" -gt 0 ] || versions=(9.6.0 8.19.26 7.17.28)
here="$(cd "$(dirname "$0")/.." && pwd)"
name="internetdata-elasticsearch-$$"
work="$(mktemp -d)"
trap 'docker ps -aq --filter "network=$name" | xargs -r docker rm -f > /dev/null
    docker network rm "$name" > /dev/null; rm -rf "$work"' EXIT
docker network create "$name" > /dev/null

run() {
    docker run --rm --detach --network "$name" --network-alias "es-$1" --name "$name-$1" -e discovery.type=single-node \
        -e xpack.security.enabled=true -e xpack.security.http.ssl.enabled=false \
        -e xpack.security.authc.api_key.enabled=true --tmpfs /usr/share/elasticsearch/data:uid=1000,gid=1000 \
        -e ELASTIC_PASSWORD=test-password -e ES_JAVA_OPTS="-Xms640m -Xmx640m" "elasticsearch:$1" > /dev/null
    docker run --rm --network "$name" -v "$here:/loader:ro" -e PYTHONDONTWRITEBYTECODE=1 "$python" \
        python3 /loader/tests/e2e.py "http://es-$1:9200"
}

declare -A runs
for version in "${versions[@]}" ; do
    run "$version" > "$work/$version.log" 2>&1 &
    runs[$version]=$!
done
failed=0
for version in "${versions[@]}" ; do
    wait "${runs[$version]}" || { failed=1; echo "Elasticsearch $version:"; }
    tail -30 "$work/$version.log"
done
exit "$failed"
