import httpx
import asyncio
import uuid
import sys

BASE_URL = "http://localhost:8000"

async def test_validation_error():
    print("Testing RFC 7807 Validation Error...")
    url = f"{BASE_URL}/api/v1/payments/initiate"
    # Bad payload (amount <= 0)
    payload = {
        "transaction_id": "test-tx-validation",
        "merchant_id": "merchant_1",
        "amount": -50.00,
        "currency": "USD",
        "payment_method": "credit_card",
        "idempotency_key": "test-idem-validation"
    }
    
    async with httpx.AsyncClient() as client:
        response = await client.post(url, json=payload)
        print(f"Status Code: {response.status_code}")
        print(f"Content-Type: {response.headers.get('content-type')}")
        data = response.json()
        print(f"Response: {data}")
        assert response.status_code == 422
        assert "invalid_params" in data
        assert data["type"] == "https://errors.mini-juspay.com/validation-error"
        print("RFC 7807 Validation Error check passed!\n")

async def test_payment_initiation_and_webhook():
    print("Testing Payment Initiation and Decoupled Webhook...")
    tx_id = f"tx-{uuid.uuid4().hex[:8]}"
    idem_key = f"idem-{uuid.uuid4().hex[:8]}"
    
    url = f"{BASE_URL}/api/v1/payments/initiate"
    payload = {
        "transaction_id": tx_id,
        "merchant_id": "merchant_1",
        "amount": 100.00,
        "currency": "USD",
        "payment_method": "credit_card",
        "idempotency_key": idem_key
    }
    
    async with httpx.AsyncClient() as client:
        # Step 1: Initiate payment
        headers = {"X-Transaction-ID": tx_id}
        response = await client.post(url, json=payload, headers=headers)
        print(f"Initiate Status Code: {response.status_code}")
        data = response.json()
        print(f"Initiate Response: {data}")
        assert response.status_code == 202
        assert data["status"] == "GATEWAY_PENDING"
        chosen_gateway = data["gateway_name"]
        print(f"Routed initially to: {chosen_gateway}")
        
        # Step 2: Test Idempotency for PENDING transaction
        response_dup = await client.post(url, json=payload, headers=headers)
        print(f"Duplicate Initiate Status Code: {response_dup.status_code}")
        data_dup = response_dup.json()
        print(f"Duplicate Initiate Response: {data_dup}")
        assert response_dup.status_code == 202
        assert data_dup["is_idempotent_response"] is True
        
        # Step 3: Wait for decoupled webhook processing (takes ~2 seconds)
        print("Waiting for webhook settlement (3 seconds)...")
        await asyncio.sleep(3.0)
        
        # Step 4: Verify ledger status has transitioned to SUCCESS or FAILED
        ledger_url = f"{BASE_URL}/api/v1/payments/transactions"
        ledger_response = await client.get(ledger_url)
        assert ledger_response.status_code == 200
        transactions = ledger_response.json()
        
        matched = [t for t in transactions if t["transaction_id"] == tx_id]
        assert len(matched) == 1
        tx_record = matched[0]
        print(f"Final status in ledger: {tx_record['status']}")
        assert tx_record["status"] in ["SUCCESS", "FAILED"]
        
        # Step 5: Test Idempotency for FINAL transaction
        response_dup_final = await client.post(url, json=payload, headers=headers)
        print(f"Duplicate Final Status Code: {response_dup_final.status_code}")
        data_dup_final = response_dup_final.json()
        print(f"Duplicate Final Response: {data_dup_final}")
        assert response_dup_final.status_code == 200
        assert data_dup_final["status"] == tx_record["status"]
        assert data_dup_final["is_idempotent_response"] is True
        print("Payment initiation, webhook, and idempotency check passed!\n")

async def test_chaos_and_failover():
    print("Testing Gateway Outage Chaos and Failover Routing...")
    # Step 1: Inject Outage into Gateway A
    print("Injecting Outage into Gateway A...")
    async with httpx.AsyncClient() as client:
        chaos_url = f"{BASE_URL}/api/v1/chaos/simulate-outage"
        res = await client.post(chaos_url, json={"gateway_name": "Gateway A", "enabled": True})
        assert res.status_code == 200
        
        # Step 2: Trigger payment
        tx_id = f"tx-failover-{uuid.uuid4().hex[:8]}"
        idem_key = f"idem-failover-{uuid.uuid4().hex[:8]}"
        initiate_url = f"{BASE_URL}/api/v1/payments/initiate"
        payload = {
            "transaction_id": tx_id,
            "merchant_id": "merchant_1",
            "amount": 150.00,
            "currency": "USD",
            "payment_method": "credit_card",
            "idempotency_key": idem_key
        }
        
        headers = {"X-Transaction-ID": tx_id}
        response = await client.post(initiate_url, json=payload, headers=headers)
        print(f"Initiate Status Code: {response.status_code}")
        data = response.json()
        print(f"Initiate Response: {data}")
        assert response.status_code == 202
        
        # Since Gateway A is simulated down, the initiation background task
        # should fail on Gateway A and immediately fail over to Gateway B or C!
        print("Waiting for routing failover (3 seconds)...")
        await asyncio.sleep(3.0)
        
        # Verify ledger records show it routed to Gateway B or C instead of Gateway A
        ledger_url = f"{BASE_URL}/api/v1/payments/transactions"
        ledger_response = await client.get(ledger_url)
        transactions = ledger_response.json()
        
        matched = [t for t in transactions if t["transaction_id"] == tx_id]
        assert len(matched) == 1
        tx_record = matched[0]
        print(f"Routed gateway: {tx_record['gateway_name']}")
        assert tx_record["gateway_name"] in ["GATEWAY B", "GATEWAY C"]
        print(f"Circuit Breaker failover routing check passed! Routed successfully to {tx_record['gateway_name']}\n")
        
        # Clean up: Remove outage simulation
        print("Cleaning up outage chaos configuration...")
        await client.post(chaos_url, json={"gateway_name": "Gateway A", "enabled": False})

async def main():
    try:
        await test_validation_error()
        await test_payment_initiation_and_webhook()
        await test_chaos_and_failover()
        print("All test suites executed successfully! The system is fully working.")
    except AssertionError as e:
        print(f"Assertion failed: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Unexpected error: {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    asyncio.run(main())
