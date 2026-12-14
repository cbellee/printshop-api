# Printshop API

An **isolated microservices-patterns learning lab**, written in Go. This is a
working first vertical slice, not a claim that every pattern is implemented.
The [React storefront](https://github.com/cbellee/printshop-spa) is maintained in
its own repository.

No existing photo service, bucket, broker, database, namespace or GitOps
configuration is used or modified. There are no real payments, uploads or
shipping integrations. Do not expose this unauthenticated lab publicly.

## What works

- Server-priced checkout with request validation and idempotency keys.
- Event-sourced order streams, with unique stream versions and full
  post-event snapshots. There is no separate authoritative mutable orders table.
- A persistent orchestrated saga: reserve stock, simulate payment, confirm; on
  payment decline, release stock before cancelling.
- CQRS: a separate projection database and query service expose order timelines.
- Transactional outbox, publisher confirms, persistent RabbitMQ messages,
  transactional inbox deduplication, bounded retries and a dead-letter queue.
- Database per service: separate PostgreSQL databases, users and access rights
  on one server. This is logical isolation, not independent database availability.
- Stateless application processes, bounded consumer concurrency, HTTP deadlines,
  JSON logs, health endpoints and basic Prometheus counters.
- Explicit projection replay, including safe repeated and out-of-order updates.

The Go executable has four independently deployed roles:

| Role | Owns | Consumes |
| --- | --- | --- |
| `api` | Commands, event store, saga | Inventory/payment results |
| `inventory` | Stock and reservations | Placement and release requests |
| `payments` | Simulated authorisation results | Payment requests |
| `projector` | Read model and event timeline | Order events |

```mermaid
flowchart LR
    UI[printshop-spa / nginx] --> API[Command API + saga]
    UI --> Q[Query service / projector]
    API <--> R[RabbitMQ]
    R <--> I[Inventory]
    R <--> P[Payment simulator]
    R --> Q
    API --> E[(Order events + outbox)]
    I --> ID[(Stock + inbox/outbox)]
    P --> PD[(Payments + inbox/outbox)]
    Q --> RD[(Read model)]
```

Prices are integer AUD cents. Each product starts with 100 units; confirmed
orders consume stock. Payment-declined orders restore their reservations.

## Run locally

Requirements: Docker with Compose, OpenSSL and Python 3 for smoke tests.
Go 1.26 is needed only for development/tests outside Docker. Clone both repos
as siblings:

```sh
git clone https://github.com/cbellee/printshop-api.git
git clone https://github.com/cbellee/printshop-spa.git
cd printshop-api
sh scripts/init-local.sh
docker compose up --build -d --wait --wait-timeout 180
python3 scripts/smoke.py
```

Open <http://localhost:18080>. Other loopback-only ports:

| Port | Purpose |
| --- | --- |
| 18081 | Command API; `/healthz`, `/readyz`, `/metrics` |
| 18082 | Query API; `/healthz`, `/readyz`, `/metrics` |
| 15439 | Printshop PostgreSQL |
| 15679 | Printshop RabbitMQ management UI |

RabbitMQ's local username is `printshop`; its random password is in the ignored
`.env`. Never commit that file. Keep `.env` with the persistent volumes:
regenerating credentials does not rotate users in an already initialised database
or broker. Database bootstrap runs only against an empty volume.

`docker compose stop` stops only this project's containers. Named volumes retain
data. Do not delete volumes or credentials just to restart the example.

Some restricted Docker hosts deny even same-user process signals. PostgreSQL
requires these signals during init and normal operation; an error such as
`pg_ctl: ... Permission denied` indicates a host-runtime problem. Do not disable
host security profiles to run this lab. Use a correctly configured development
host or the repository's hosted CI integration tests instead.

## API

- `GET /api/catalog` on the command service.
- `POST /api/checkout/orders`, with a non-empty `Idempotency-Key` header:

  ```json
  {
    "items": [{"productId": "classic-6x4", "quantity": 2}],
    "declinePayment": false
  }
  ```

  Returns `202` with the accepted order. Repeating the same request/key returns
  the original response; reusing the key for a different request returns `409`.
- `GET /api/orders` on the projector returns up to 100 orders.
- `GET /api/orders/{id}` returns `{ "order": {...}, "events": [...] }`.
  A newly accepted order can briefly return `404` until projected.

The timeline contains the order service's durable events, not every internal
broker message. A successful order has `order.placed`,
`order.payment-requested`, `order.confirmed`; declined payment adds
`order.release-requested` before `order.cancelled`.

## Test and observe

```sh
go test -race ./...
go vet ./...
python3 scripts/smoke.py
```

To run database integration tests after the smoke test, stop the application
consumers so they do not race the deliberately injected test events:

```sh
docker compose stop api inventory payments projector spa
set -a
. ./.env
set +a
PRINTSHOP_INTEGRATION=1 go test -race -count=1 ./internal/shop
```

These tests write synthetic lab orders and outbox records. They are for this
disposable local example, never a deployment holding useful data.

To replay persisted order events into the read model:

```sh
docker compose run --rm \
  -e PROJECTION_DATABASE_URL="postgres://printshop_projector:${PROJECTOR_DB_PASSWORD}@postgres:5432/printshop_projector?sslmode=disable" \
  api replay
```

Load the generated `.env` into your shell as above first. Replay upserts order
snapshots and timelines; it does not delete existing data or publish events.

Useful experiments:

1. Select **Decline payment**: observe compensation before cancellation.
2. Stop `payments`, submit an order, restart it: the durable queue drains.
3. Stop `rabbitmq`, submit directly to the command API, restart the broker:
   committed outbox entries are published after reconnection. Kubernetes
   readiness removes disconnected services from routing, so this direct command
   experiment is specifically a local Docker exercise.
4. Inspect `/metrics` and logs. `printshop.dead` must be monitored; exhausted
   processing retries require diagnosis and explicit operator redelivery.

Broker publication is at-least-once, never globally exactly-once. A crash
between broker confirmation and the outbox commit can redeliver the same event;
the inbox and business keys prevent duplicate effects. Processing retries use
bounded exponential delays; jitter and richer transient/permanent classification
are future work. There is no automated saga timeout/reconciliation worker yet.
Published outbox/inbox/event records are not automatically pruned.

## Kubernetes / Talos

The standalone [Helm chart](deploy/helm/printshop) installs **only into the
`printshop` namespace** and refuses other namespaces. It provisions its own
PostgreSQL and RabbitMQ StatefulSets and PVCs, five application Deployments and
ClusterIP Services. It does not depend on the photo app or its infrastructure.

1. Let both repositories' CI jobs publish their `sha-<full-commit>` images.
   Ensure the GHCR packages are publicly readable before deploying; otherwise
   arrange registry credentials before use.
2. Create the namespace and a fresh Secret. The following emits credentials
   directly to `kubectl`; do not print them into logs or commit plaintext:

   ```sh
   kubectl create namespace printshop
   python3 scripts/kubernetes-secret.py | kubectl apply -f -
   ```

   Run this **once**, not on each deployment. Store the generated Secret securely
   and back it up. For Flux, encrypt it with your existing SOPS recipient and
   reconcile it before the HelmRelease; do not generate new credentials on each
   reconciliation.
3. Review storage and available capacity, then install:

   ```sh
   helm upgrade --install printshop deploy/helm/printshop \
     --namespace printshop \
     --set apiImage.tag=sha-<api-commit> \
     --set spaImage.tag=sha-<spa-commit> \
     --wait --timeout 5m
   kubectl -n printshop port-forward service/spa 18080:8080
   ```

The default `local-path` class matches the existing Talos platform. It is
node-local, not replicated or backed up. The example is **single-instance,
non-HA**; back up PostgreSQL and RabbitMQ before retaining useful data.
The image bootstrap creates database users only once; credential rotation needs
an explicit database/broker procedure, not just a Secret update.

For internal HTTPS, enable `gateway.enabled` and supply `gateway.issuerName`
for your existing cert-manager ClusterIssuer. The chart creates its **own**
Cilium Gateway, certificate and HTTPRoute. Arrange internal DNS for
your chosen hostname (override `gateway.hostname`) and trust the issuing CA. Gateway/cert-manager
CRDs must already exist. Internal exposure does not add authentication.

No live cluster changes are performed by this repository's CI. Adding a Flux
source/HelmRelease to the Talos GitOps repository is a separate, reviewed step.
Transport encryption for internal database/broker traffic, authentication,
network-policy hardening, HA and disaster recovery are not implemented here.

Validate manifests without contacting a cluster:

```sh
helm lint deploy/helm/printshop -n printshop \
  --set apiImage.tag=test --set spaImage.tag=test
helm template printshop deploy/helm/printshop -n printshop \
  --set apiImage.tag=test --set spaImage.tag=test
```

## Pattern roadmap

Based on [the article](https://reactjava.substack.com/p/19-essential-microservices-patterns):

| Status | Patterns |
| --- | --- |
| Implemented in this slice | Saga, event sourcing, CQRS, database per service, async messaging, smart endpoints/dumb pipes, stateless services, bounded retry |
| Basic mechanisms, not complete demonstrations | Gateway/reverse proxy, Kubernetes service discovery, concurrency/resource bulkheads |
| Planned exercises | Circuit breaker, Dapr sidecars, distinct customer/admin BFFs, shadow deployment, consumer-driven contracts, polyglot persistence, optional sharding |

No Dapr components or shared platform changes are needed for this slice.
PostgreSQL + RabbitMQ does not by itself count as polyglot persistence:
the planned cache/object storage will provide that demonstration. CI smoke
tests are not consumer-driven contract tests.
