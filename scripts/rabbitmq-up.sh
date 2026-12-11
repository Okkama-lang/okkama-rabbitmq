#!/usr/bin/env bash
# Starts one local RabbitMQ broker for the tests (Docker): AMQP on
# RABBITMQ_PORT, AMQPS with certificates from scripts/test-certs.sh on
# RABBITMQ_TLS_PORT, the virtual host "okkama", and three users:
#   okkama           all permissions on "okkama" (password RABBITMQ_TEST_PASSWORD)
#   okkama_reader    may only read (for refusal tests)
#   okkama-external  no password; logs in with the client certificate (SASL EXTERNAL)
# The passwords below are placeholders for a throwaway local container, not secrets.
#
#   scripts/rabbitmq-up.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
IMAGE="${RABBITMQ_IMAGE:-rabbitmq:4.4.1-alpine}"
NAME="${RABBITMQ_CONTAINER:-okkama-rabbitmq-test}"
PORT="${RABBITMQ_PORT:-35672}"
TLS_PORT="${RABBITMQ_TLS_PORT:-35671}"
PASSWORD="${RABBITMQ_TEST_PASSWORD:-okkama-test-only}"
"$ROOT/scripts/test-certs.sh" "$ROOT/.test/certs" >/dev/null
CONF="$ROOT/.test/rabbitmq"
mkdir -p "$CONF"
cat > "$CONF/rabbitmq.conf" <<CONFIG
loopback_users = none
listeners.tcp.default = 5672
listeners.ssl.default = 5671
ssl_options.cacertfile = /etc/okkama-certs/ca.pem
ssl_options.certfile = /etc/okkama-certs/server-cert.pem
ssl_options.keyfile = /etc/okkama-certs/server-key.pem
ssl_options.verify = verify_peer
ssl_options.fail_if_no_peer_cert = false
auth_mechanisms.1 = PLAIN
auth_mechanisms.2 = EXTERNAL
ssl_cert_login_from = common_name
default_vhost = okkama
default_user = okkama
default_pass = $PASSWORD
default_permissions.configure = .*
default_permissions.read = .*
default_permissions.write = .*
CONFIG
echo '[rabbitmq_auth_mechanism_ssl].' > "$CONF/enabled_plugins"
chmod 644 "$CONF"/*
if docker container inspect "$NAME" >/dev/null 2>&1; then
    docker start "$NAME" >/dev/null
else
    docker run -d --name "$NAME" --hostname okkama-rabbitmq \
        -p "127.0.0.1:$PORT:5672" -p "127.0.0.1:$TLS_PORT:5671" \
        --memory 1g --cpus 2 \
        -v "$ROOT/.test/certs:/etc/okkama-certs:ro" \
        -v "$CONF/rabbitmq.conf:/etc/rabbitmq/conf.d/90-okkama.conf:ro" \
        -v "$CONF/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro" \
        "$IMAGE" >/dev/null
fi
# Every exec runs as the broker's user: one run as root before the broker
# starts would create an Erlang cookie the broker cannot read.
for _ in $(seq 1 120); do
    if docker exec -u rabbitmq "$NAME" rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
if ! docker exec -u rabbitmq "$NAME" rabbitmq-diagnostics -q check_port_connectivity >/dev/null 2>&1; then
    echo "RabbitMQ did not start" >&2
    docker logs --tail 40 "$NAME" >&2
    exit 1
fi
ctl() { docker exec -u rabbitmq "$NAME" rabbitmqctl -q "$@" >/dev/null 2>&1; }
ctl add_user okkama_reader reader-test-only || true
ctl set_permissions -p okkama okkama_reader '^$' '^$' '.*'
ctl add_user okkama-external unused-test-only || true
ctl clear_password okkama-external
ctl set_permissions -p okkama okkama-external '.*' '.*' '.*'
echo "RabbitMQ $IMAGE on 127.0.0.1:$PORT (TLS $TLS_PORT), container $NAME"
