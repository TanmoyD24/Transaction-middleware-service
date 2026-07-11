# Mini-Juspay Smart Router

A production-ready, high-throughput financial routing middleware implemented in Python using FastAPI, PostgreSQL (async via SQLAlchemy), Redis (for locking and metadata tracking), and Docker. 

This repository implements the core routing and circuit breaker patterns required to orchestrate multi-gateway transactions with high reliability, automated failover, idempotency, and chaos-testing configurations.

---

## Key Features

1. **Idempotency & Concurrent Locking Layer**
   * Double-spend protection utilizing Redis transient locks on transaction IDs (TTL: 10 seconds).
   * Strict database idempotency checks via unique database keys, returning historical states for duplicate transactions (HTTP 200 for completed, HTTP 202 for pending).
   * Immutable payment ledger logging starting at `PAYMENT_INITIATED`.

2. **Dynamic Routing Engine**
   * Smart gateway score evaluator: `Score = Success Rate - Average Latency (in seconds)`.
   * Health metrics are calculated dynamically over a rolling 60-second window stored in Redis.
   * Auto-prioritization evaluates eligible mock gateways (Gateway A, B, C) and sends traffic to the highest-scoring provider.

3. **Resilient Circuit Breaker**
   * **CLOSED**: Normal operations.
   * **OPEN**: Auto-trips when a gateway's failure or timeout rate exceeds 5% in a rolling 60-second window. The router immediately bypasses the gateway and attempts routing on the next healthiest option.
   * **HALF-OPEN**: Initiates after a 300-second cooldown period. Allows a 10% canary traffic allocation. Successful canary settlements transition the circuit back to **CLOSED**; any canary failure returns it to **OPEN**.

4. **Decoupled Asynchronous Settlement**
   * Initial transaction execution registers as `GATEWAY_PENDING` and returns an immediate HTTP `202 Accepted` response.
   * Decentralized gateway settlement executes in background worker pools.
   * Exposes a webhook listener `/api/v1/webhooks/{gateway_name}` with HMAC-SHA256 signature verification to transition transactions to terminal states (`SUCCESS` or `FAILED`).

5. **Diagnostic Chaos Control Panel**
   * Admin routes to simulate network latency (up to 8,000ms), complete outages (returning hard HTTP 504s), or payload schema corruption (dropping required fields).
   * Fully structured JSON logging (`structlog`) with unified correlation headers (`X-Transaction-ID`).

---

## File Structure

```text
├── main.py              # Main FastAPI application, middleware, and mock gateways
├── models.py            # SQLAlchemy database models and configuration
├── routing.py           # Routing score logic, circuit breaker state machine, and gateway HTTP client
├── chaos.py             # Chaos endpoints router
├── index.html           # Realtime dark-mode HTML monitor dashboard
├── Dockerfile           # Web application container build file
├── docker-compose.yml   # Multi-container service definitions
├── requirements.txt     # Python application package dependencies
└── test_smart_router.py # Integration test script checking validation, webhook lifecycle, and failover
```

---

## Getting Started

### Prerequisites
* Docker
* Docker Compose

### Launching the Stack

Run the following command in the project root to build and boot the services (PostgreSQL, Redis, and FastAPI):

```bash
docker compose up --build
```

The database tables are automatically generated on application startup.

### Accessing the Dashboard

Once the services are active, open your web browser and navigate to:
```text
http://localhost:8000
```
This loads the HTML operations dashboard to simulate transactions, view real-time ledger records, and manage gateway chaos configurations.

---

## API Reference

### 1. Payment Endpoints

#### Initiate Payment
* **Route**: `POST /api/v1/payments/initiate`
* **Headers**: `X-Transaction-ID: <string>` (Optional, will auto-generate if missing)
* **Payload**:
  ```json
  {
    "transaction_id": "tx-10001",
    "merchant_id": "merchant_99",
    "amount": 150.00,
    "currency": "USD",
    "payment_method": "credit_card",
    "idempotency_key": "idem-key-10001"
  }
  ```
* **Response (HTTP 202)**:
  ```json
  {
    "transaction_id": "tx-10001",
    "status": "GATEWAY_PENDING",
    "gateway_name": "gateway_a"
  }
  ```

#### Webhook Settlement
* **Route**: `POST /api/v1/webhooks/{gateway_name}`
* **Headers**: `X-Gateway-Signature: <hmac-sha256-hex>`
* **Payload**:
  ```json
  {
    "transaction_id": "tx-10001",
    "status": "SUCCESS",
    "amount": 150.00,
    "currency": "USD"
  }
  ```

---

### 2. Administrative Chaos Control

#### Simulate Latency
* **Route**: `POST /api/v1/chaos/simulate-latency`
* **Payload**:
  ```json
  {
    "gateway_name": "Gateway A",
    "latency_ms": 3000
  }
  ```

#### Simulate Outage
* **Route**: `POST /api/v1/chaos/simulate-outage`
* **Payload**:
  ```json
  {
    "gateway_name": "Gateway A",
    "enabled": true
  }
  ```

#### Corrupt Outbound Payload
* **Route**: `POST /api/v1/chaos/corrupt-payload`
* **Payload**:
  ```json
  {
    "gateway_name": "Gateway A",
    "enabled": true
  }
  ```

---

## Running Integration Tests

To run the automated validation test suite, copy the test file to the web container and execute it:

```bash
# Copy test script to the running container
docker cp test_smart_router.py juspay-web-1:/app/test_smart_router.py

# Run the test suite inside the container
docker exec -it juspay-web-1 python test_smart_router.py
```
