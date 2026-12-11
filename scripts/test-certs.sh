#!/usr/bin/env bash
# Test-only TLS material: a CA, a server certificate for localhost/127.0.0.1
# and a client certificate (CN okkama-external, for SASL EXTERNAL) signed by
# it, and an unrelated CA for negative verification tests. Generated on every
# machine; never commit the output.
set -euo pipefail
OUT="${1:-$(cd "$(dirname "$0")/.." && pwd)/.test/certs}"
mkdir -p "$OUT"
cd "$OUT"
if [[ -f server-cert.pem && -f client-cert.pem && -f ca.pem && -f other-ca.pem ]]; then
    echo "certificates exist in $OUT"
    exit 0
fi
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=okkama-rabbitmq test CA" \
    -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=unrelated test CA" \
    -keyout other-ca-key.pem -out other-ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
    -keyout server-key.pem -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
    -extfile server.ext -out server-cert.pem 2>/dev/null
# PKCS#8 key (openssl 3 writes PKCS#8 by default with -nodes).
openssl req -newkey rsa:2048 -nodes -subj "/CN=okkama-external" \
    -keyout client-key.pem -out client.csr 2>/dev/null
printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
    -extfile client.ext -out client-cert.pem 2>/dev/null
rm -f server.csr server.ext client.csr client.ext ca.srl
# The broker runs as an unprivileged user in the official image.
chmod 644 ./*.pem
echo "certificates written to $OUT"
