#!/usr/bin/env python3
"""Emit a fresh Secret for encryption; never writes credentials to the repo."""
import json
import secrets
import sys

passwords = {
    key: secrets.token_hex(24)
    for key in (
        "POSTGRES_PASSWORD", "API_DB_PASSWORD", "INVENTORY_DB_PASSWORD",
        "PAYMENTS_DB_PASSWORD", "PROJECTOR_DB_PASSWORD", "RABBITMQ_PASSWORD",
    )
}
data = dict(passwords)
for role in ("api", "inventory", "payments", "projector"):
    data[f"{role.upper()}_DATABASE_URL"] = (
        f"postgres://printshop_{role}:{passwords[f'{role.upper()}_DB_PASSWORD']}"
        f"@postgres:5432/printshop_{role}?sslmode=disable"
    )
data["AMQP_URL"] = f"amqp://printshop:{passwords['RABBITMQ_PASSWORD']}@rabbitmq:5672/"
json.dump({
    "apiVersion": "v1", "kind": "Secret",
    "metadata": {"name": "printshop-secrets", "namespace": "printshop"},
    "type": "Opaque", "stringData": data,
}, sys.stdout, indent=2)
sys.stdout.write("\n")
