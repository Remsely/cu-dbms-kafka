#!/usr/bin/env bash
set -euo pipefail

container="${COMPOSE_PROJECT_NAME:?}-streams-1"
out="results/${OUTPUT_PREFIX:?}"
mkdir -p "$out"

log() {
    printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"
}

restart() {
    if ! kill -0 "$generator" 2>/dev/null; then
        echo "Generator exited before the scheduled stop" >&2
        exit 1
    fi

    log docker kill "$container"
    docker kill "$container" > /dev/null
    sleep 15
    log docker start "$container"
    docker start "$container" > /dev/null
}

{
    log "Starting generator"
    docker compose run --rm -T tools generate.sh &
    generator=$!

    sleep 45
    restart
    sleep 60
    restart

    wait "$generator"
    log "Generator finished"
} 2>&1 | tee "$out/failures.log"
