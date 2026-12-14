#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ -e .env ]; then
  echo ".env already exists; refusing to overwrite credentials." >&2
  exit 1
fi
umask 077
(
  set -C
  for key in POSTGRES_PASSWORD API_DB_PASSWORD INVENTORY_DB_PASSWORD PAYMENTS_DB_PASSWORD PROJECTOR_DB_PASSWORD RABBITMQ_PASSWORD; do
    printf '%s=%s\n' "$key" "$(openssl rand -hex 24)"
  done > .env
)
echo "Created .env with isolated local credentials. Do not commit it."
