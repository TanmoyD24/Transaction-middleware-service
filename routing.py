import os
import json
import time
import random
import httpx
import structlog
import redis.asyncio as redis

logger = structlog.get_logger()

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
redis_client = redis.from_url(REDIS_URL, decode_responses=True)

GATEWAYS = ["gateway_a", "gateway_b", "gateway_c"]

async def record_gateway_metric(gateway_name: str, success: bool, latency: float):
    now = time.time()
    payload = json.dumps({
        "success": success,
        "latency": latency,
        "timestamp": now
    })
    
    # Store metric in sorted set
    await redis_client.zadd(f"gateway:{gateway_name}:history", {payload: now})
    # Remove metrics older than 60s
    await redis_client.zremrangebyscore(f"gateway:{gateway_name}:history", "-inf", now - 60)
    
    # Check circuit breaker status change
    await evaluate_circuit_breaker(gateway_name, success, now)

async def evaluate_circuit_breaker(gateway_name: str, success: bool, now: float):
    await redis_client.zremrangebyscore(f"gateway:{gateway_name}:history", "-inf", now - 60)
    records = await redis_client.zrange(f"gateway:{gateway_name}:history", 0, -1)
    
    state = await redis_client.get(f"circuit_breaker:{gateway_name}:state") or "CLOSED"
    
    if state == "HALF-OPEN":
        if success:
            await redis_client.set(f"circuit_breaker:{gateway_name}:state", "CLOSED")
            logger.info("Circuit breaker transitioned back to CLOSED after successful canary", gateway=gateway_name)
        else:
            await redis_client.set(f"circuit_breaker:{gateway_name}:state", "OPEN")
            await redis_client.set(f"circuit_breaker:{gateway_name}:tripped_at", str(now))
            logger.warn("Circuit breaker returned to OPEN after failed canary", gateway=gateway_name)
        return

    if not records:
        return
        
    total = len(records)
    failures = 0
    for r in records:
        data = json.loads(r)
        if not data.get("success", True):
            failures += 1
            
    failure_rate = failures / total
    
    if state == "CLOSED":
        # Trip if failure rate > 5% within rolling 60s and total requests >= 5
        if total >= 5 and failure_rate > 0.05:
            await redis_client.set(f"circuit_breaker:{gateway_name}:state", "OPEN")
            await redis_client.set(f"circuit_breaker:{gateway_name}:tripped_at", str(now))
            logger.warn(
                "Circuit breaker tripped to OPEN state",
                gateway=gateway_name,
                failure_rate=failure_rate,
                total_requests=total
            )

async def get_circuit_breaker_state(gateway_name: str) -> str:
    state = await redis_client.get(f"circuit_breaker:{gateway_name}:state") or "CLOSED"
    
    if state == "OPEN":
        tripped_at_str = await redis_client.get(f"circuit_breaker:{gateway_name}:tripped_at")
        if tripped_at_str:
            tripped_at = float(tripped_at_str)
            now = time.time()
            if now - tripped_at > 300:  # 300 seconds cooldown
                state = "HALF-OPEN"
                await redis_client.set(f"circuit_breaker:{gateway_name}:state", "HALF-OPEN")
                await redis_client.delete(f"circuit_breaker:{gateway_name}:tripped_at")
                logger.info("Circuit breaker transitioned to HALF-OPEN state", gateway=gateway_name)
    return state

async def get_gateway_routing_score(gateway_name: str):
    now = time.time()
    await redis_client.zremrangebyscore(f"gateway:{gateway_name}:history", "-inf", now - 60)
    records = await redis_client.zrange(f"gateway:{gateway_name}:history", 0, -1)
    
    if not records:
        return 1.0, 0.0, 1.0  # success_rate=1.0, latency=0.0, score=1.0
        
    total = len(records)
    successes = 0
    total_latency = 0.0
    for r in records:
        data = json.loads(r)
        if data.get("success", True):
            successes += 1
        total_latency += data.get("latency", 0.0)
        
    success_rate = successes / total
    avg_latency = total_latency / total
    score = success_rate - avg_latency
    return success_rate, avg_latency, score

async def get_eligible_gateways() -> list:
    eligible = []
    for g in GATEWAYS:
        state = await get_circuit_breaker_state(g)
        success_rate, avg_latency, score = await get_gateway_routing_score(g)
        
        if state == "OPEN":
            logger.debug("Gateway skipped - Circuit Breaker OPEN", gateway=g)
            continue
        elif state == "HALF-OPEN":
            # 10% canary traffic allocation
            if random.random() < 0.10:
                logger.info("Gateway selected as canary in HALF-OPEN state", gateway=g)
                eligible.append((g, score, True))  # True indicates it is a canary request
            else:
                logger.debug("Gateway skipped - HALF-OPEN canary allocation rejected", gateway=g)
                continue
        else:
            eligible.append((g, score, False))
            
    # Sort by score descending
    eligible.sort(key=lambda x: x[1], reverse=True)
    return eligible

class GatewayClient:
    def __init__(self, base_url: str):
        self.base_url = base_url

    async def initiate_payment(self, gateway_name: str, transaction_id: str, amount: float, currency: str, payment_method: str) -> dict:
        url = f"{self.base_url}/mock/gateway/{gateway_name}/process"
        
        payload = {
            "transaction_id": transaction_id,
            "amount": amount,
            "currency": currency,
            "payment_method": payment_method
        }
        
        # Intercept and corrupt payload if chaos enabled
        corrupt = await redis_client.get(f"chaos:corrupt:{gateway_name}")
        if corrupt == "true":
            logger.warn("Chaos injection: corrupting outbound payload schema fields", gateway=gateway_name)
            corrupted_payload = payload.copy()
            if "amount" in corrupted_payload:
                del corrupted_payload["amount"]
            if "transaction_id" in corrupted_payload:
                del corrupted_payload["transaction_id"]
            payload = corrupted_payload
            
        start_time = time.time()
        async with httpx.AsyncClient(timeout=10.0) as client:
            try:
                response = await client.post(url, json=payload)
                latency = time.time() - start_time
                
                if response.status_code >= 500:
                    return {
                        "success": False,
                        "status_code": response.status_code,
                        "latency": latency,
                        "error": response.text
                    }
                elif response.status_code == 422:
                    return {
                        "success": False,
                        "status_code": response.status_code,
                        "latency": latency,
                        "error": "Unprocessable Entity (corrupted payload)"
                    }
                else:
                    return {
                        "success": True,
                        "status_code": response.status_code,
                        "latency": latency,
                        "data": response.json()
                    }
            except Exception as e:
                latency = time.time() - start_time
                logger.error("Gateway call encountered network exception", gateway=gateway_name, error=str(e))
                return {
                    "success": False,
                    "status_code": 504,
                    "latency": latency,
                    "error": str(e)
                }
