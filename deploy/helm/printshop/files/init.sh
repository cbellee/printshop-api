#!/bin/sh
set -eu

psql --set=ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=api_password="$API_DB_PASSWORD" \
  --set=inventory_password="$INVENTORY_DB_PASSWORD" \
  --set=payments_password="$PAYMENTS_DB_PASSWORD" \
  --set=projector_password="$PROJECTOR_DB_PASSWORD" <<'SQL'
CREATE ROLE printshop_api LOGIN PASSWORD :'api_password';
CREATE ROLE printshop_inventory LOGIN PASSWORD :'inventory_password';
CREATE ROLE printshop_payments LOGIN PASSWORD :'payments_password';
CREATE ROLE printshop_projector LOGIN PASSWORD :'projector_password';
CREATE DATABASE printshop_api OWNER printshop_api;
CREATE DATABASE printshop_inventory OWNER printshop_inventory;
CREATE DATABASE printshop_payments OWNER printshop_payments;
CREATE DATABASE printshop_projector OWNER printshop_projector;
REVOKE CONNECT ON DATABASE printshop_api FROM PUBLIC;
REVOKE CONNECT ON DATABASE printshop_inventory FROM PUBLIC;
REVOKE CONNECT ON DATABASE printshop_payments FROM PUBLIC;
REVOKE CONNECT ON DATABASE printshop_projector FROM PUBLIC;
SQL
