#!/bin/sh
set -eu

prefix=${1:-}
max_prefix_length=214
if [ "$#" -ne 1 ] || [ -z "$prefix" ] || [ "${#prefix}" -gt "$max_prefix_length" ]; then
    echo "Usage: create-topics.sh <prefix> (max $max_prefix_length characters)" >&2
    exit 2
fi

case "$prefix" in
    -*|*[!a-zA-Z0-9._-]*)
        echo "Invalid topic prefix: $prefix" >&2
        exit 2
        ;;
esac

recreate_topic() {
    topic=$1
    policy=$2

    kafka-topics.sh --bootstrap-server "$BS" --delete --if-exists --topic "\Q$topic\E"
    kafka-topics.sh --bootstrap-server "$BS" --create --topic "$topic" \
        --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 \
        --config cleanup.policy="$policy" \
        --config retention.ms=-1 \
        --config retention.bytes=-1
}

recreate_topic transfers delete
recreate_topic "$prefix.ledger" delete
recreate_topic "$prefix.balances" compact
recreate_topic "$prefix.duplicates" delete
