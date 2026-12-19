#!/usr/bin/env bash
set -euo pipefail

container="${COMPOSE_PROJECT_NAME:?}-streams-1"
out="results/${OUTPUT_PREFIX:?}"
mkdir -p "$out"

log() {
    printf '%s %s\n' "$(date -u +%FT%TZ)" "$*"
}

docker compose run --rm -T tools generate.sh 2>&1 |
while IFS= read -r line; do
    log "$line"
    case "$line" in
        *"отправлено 2000 из "*|*"отправлено 6000 из "*)
            log docker kill "$container"
            docker kill "$container" > /dev/null
            sleep 15
            log docker start "$container"
            docker start "$container" > /dev/null
            ;;
    esac
done | tee "$out/failures.log"
