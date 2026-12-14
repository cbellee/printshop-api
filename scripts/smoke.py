#!/usr/bin/env python3
"""Verify the deployed command -> saga -> projection path without dependencies."""
import json
import os
import time
import urllib.error
import urllib.request
import uuid

BASE = os.environ.get("PRINTSHOP_URL", "http://127.0.0.1:18080")


def request(path, data=None, key=None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(BASE + path, data=body, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def await_order(order_id, status):
    deadline = time.monotonic() + 40
    last = None
    while time.monotonic() < deadline:
        code, last = request("/api/orders/" + order_id)
        if code == 200 and last["order"]["status"] == status:
            return last
        if code not in (200, 404):
            raise AssertionError((code, last))
        time.sleep(0.3)
    raise AssertionError(f"Order did not reach {status}: {last}")


def main():
    deadline = time.monotonic() + 60
    while True:
        try:
            code, catalog = request("/api/catalog")
            if code == 200:
                break
        except (OSError, ValueError):
            if time.monotonic() >= deadline:
                raise
        if time.monotonic() >= deadline:
            raise AssertionError("Catalog did not become ready")
        time.sleep(0.5)
    code, catalog = request("/api/catalog")
    assert code == 200 and len(catalog) == 3, (code, catalog)
    for decline, expected in ((False, "confirmed"), (True, "cancelled")):
        key = str(uuid.uuid4())
        body = {"items": [{"productId": catalog[0]["id"], "quantity": 1}], "declinePayment": decline}
        code, order = request("/api/checkout/orders", body, key)
        assert code == 202, (code, order)
        code, same = request("/api/checkout/orders", body, key)
        assert code == 202 and same == order, (code, same)
        changed = {**body, "declinePayment": not decline}
        code, conflict = request("/api/checkout/orders", changed, key)
        assert code == 409, (code, conflict)
        detail = await_order(order["id"], expected)
        expected_types = (
            ["order.placed", "order.payment-requested", "order.confirmed"]
            if not decline else
            ["order.placed", "order.payment-requested", "order.release-requested", "order.cancelled"]
        )
        assert [event["type"] for event in detail["events"]] == expected_types, detail
        assert detail["order"]["totalCents"] == catalog[0]["priceCents"], detail
        print(f"PASS: {expected}, idempotent checkout, conflict detection and ordered event timeline")
    code, error = request("/api/checkout/orders", {"items": []}, str(uuid.uuid4()))
    assert code == 400, (code, error)
    print("PASS: invalid checkout rejected")


if __name__ == "__main__":
    main()
