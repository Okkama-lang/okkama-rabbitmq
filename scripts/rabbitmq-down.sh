#!/usr/bin/env bash
# Stops the test broker; --remove also deletes the container and its data.
set -euo pipefail
NAME="${RABBITMQ_CONTAINER:-okkama-rabbitmq-test}"
if [[ "${1:-}" == "--remove" ]]; then
    docker rm -f "$NAME" >/dev/null 2>&1 || true
else
    docker stop "$NAME" >/dev/null 2>&1 || true
fi
