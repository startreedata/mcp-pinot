#!/usr/bin/env bash
# Start or remove a disposable local Pinot cluster with two servers.
#
#   scripts/pinot_conformance_cluster.sh up apachepinot/pinot:1.6.0@sha256:<digest>
#   scripts/pinot_conformance_cluster.sh down
#
# It uses ports 9000 (controller) and 8099 (broker) of 127.0.0.1, so one cluster runs
# at a time. Every container and the network are named psm-conformance-*.
set -euo pipefail

name=psm-conformance
parts=(server-2 server-1 broker controller zookeeper)

down() {
  for part in "${parts[@]}"; do
    docker rm --force --volumes "$name-$part" >/dev/null 2>&1 || true
  done
  docker network rm "$name" >/dev/null 2>&1 || true
}

start() {
  local part=$1 publish=()
  shift
  case $part in
    controller) publish=(--publish 127.0.0.1:9000:9000) ;;
    broker) publish=(--publish 127.0.0.1:8099:8099) ;;
  esac
  docker run --detach --name "$name-$part" --network "$name" \
    --env JAVA_OPTS="-Xms256m -Xmx1g" \
    ${publish[@]+"${publish[@]}"} "$image" "$@" >/dev/null
}

await() {
  local what=$1
  shift
  for _ in $(seq 1 90); do
    if "$@" >/dev/null 2>&1; then
      return
    fi
    sleep 2
  done
  echo "Timed out waiting for $what. See: docker logs $name-$what" >&2
  exit 1
}

two_servers() {
  [[ $(curl --fail --silent http://127.0.0.1:9000/instances | grep -o 'Server_' | wc -l) -eq 2 ]]
}

case ${1:-} in
  up)
    image=${2:-}
    if [[ $image != *@sha256:* ]]; then
      echo "Give the image with the digest that you verified: name:tag@sha256:..." >&2
      exit 2
    fi
    docker network create "$name" >/dev/null
    cluster=(-zkAddress "$name-zookeeper:2181" -clusterName "$name")
    start zookeeper StartZookeeper
    start controller StartController "${cluster[@]}" \
      -controllerHost "$name-controller" -controllerPort 9000
    await controller curl --fail --silent http://127.0.0.1:9000/health
    start broker StartBroker "${cluster[@]}"
    start server-1 StartServer "${cluster[@]}"
    start server-2 StartServer "${cluster[@]}"
    await broker curl --fail --silent http://127.0.0.1:8099/health
    await server-2 two_servers
    echo "Two servers are up."
    ;;
  down) down ;;
  *)
    echo "Usage: $0 up <image@sha256:digest> | down" >&2
    exit 2
    ;;
esac
