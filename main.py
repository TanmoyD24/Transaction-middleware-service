import os
import hmac
import hashlib
import random
import asyncio
import uuid
import logging
import structlog
import httpx
from fastapi import FastAPI, Depends, Request, BackgroundTasks, HTTPException, status
from fastapi.responses import JSONResponse, FileResponse
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.middleware.base import BaseHTTPMiddleware

# Initialize Structured Logging
logging.basicConfig(level=logging.INFO, format="%(message)s")
structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.PrintLoggerFactory(),
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    cache_logger_on_first_use=True,
)
logger = structlog.get_logger()

# Imports from modular files
from models import get_db, init_db, PaymentLedger, async_session
from routing import redis_client, get_eligible_gateways, GatewayClient, record_gateway_metric
from chaos import router as chaos_router

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "super_secret_juspay_key")

app = FastAPI(title="Mini-Juspay Smart Router API", version="1.0.0")

# Correlation ID Middleware
class CorrelationIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        correlation_id = request.headers.get("X-Transaction-ID") or request.headers.get("x-transaction-id")
        if not correlation_id:
            correlation_id = str(uuid.uuid4())
            
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(transaction_id=correlation_id)
        request.state.transaction_id = correlation_id
        
        response = await call_next(request)
        response.headers["X-Transaction-ID"] = correlation_id
        return response

app.add_middleware(CorrelationIdMiddleware)

# RFC 7807 Global Exception Handlers
@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    invalid_params = []
    for error in exc.errors():
        invalid_params.append({
            "name": " -> ".join(str(x) for x in error["loc"]),
            "reason": error["msg"]
        })
    
    problem = {
        "type": "https://errors.mini-juspay.com/validation-error",
        "title": "Unprocessable Entity",
        "status": 422,
        "detail": "The request payload failed validation checks.",
        "instance": request.url.path,
        "invalid_params": invalid_params
    }
    return JSONResponse(
        status_code=422,
        content=problem,
        headers={"Content-Type": "application/problem+json"}
    )

@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    problem = {
        "type": f"https://errors.mini-juspay.com/http-error-{exc.status_code}",
        "title": exc.detail if isinstance(exc.detail, str) else "HTTP Error",
        "status": exc.status_code,
        "detail": str(exc.detail),
        "instance": request.url.path
    }
    return JSONResponse(
        status_code=exc.status_code,
        content=problem,
        headers={"Content-Type": "application/problem+json"}
    )

# Pydantic v2 schemas
class PaymentInitiateRequest(BaseModel):
    transaction_id: str = Field(..., min_length=1)
    merchant_id: str = Field(..., min_length=1)
    amount: float = Field(..., gt=0)
    currency: str = Field(..., min_length=3, max_length=3)
    payment_method: str = Field(..., min_length=1)
    idempotency_key: str = Field(..., min_length=1)

class WebhookPayload(BaseModel):
    transaction_id: str
    status: str
    amount: float
    currency: str

# Decoupled background task to coordinate gateway calls and failovers
async def initiate_gateway_call_task(transaction_id: str, eligible_gateways: list, payload: dict):
    structlog.contextvars.bind_contextvars(transaction_id=transaction_id)
    logger.info("Starting background gateway execution", transaction_id=transaction_id)
    
    gateway_client = GatewayClient(base_url=os.getenv("WEBHOOK_BASE_URL", "http://web:8000"))
    success = False
    
    from sqlalchemy import select
    async with async_session() as db:
        stmt = select(PaymentLedger).where(PaymentLedger.transaction_id == transaction_id)
        result = await db.execute(stmt)
        db_record = result.scalar_one_or_none()
        
        if not db_record:
            logger.error("Ledger record not found for background execution", transaction_id=transaction_id)
            return

        for gateway_name, score, is_canary in eligible_gateways:
            logger.info("Attempting payment initiation", gateway=gateway_name, is_canary=is_canary)
            
            res = await gateway_client.initiate_payment(
                gateway_name=gateway_name,
                transaction_id=transaction_id,
                amount=float(db_record.amount),
                currency=db_record.currency,
                payment_method=db_record.payment_method
            )
            
            if res["success"]:
                logger.info("Gateway initiation succeeded, waiting for webhook settlement", gateway=gateway_name, latency=res["latency"])
                db_record.gateway_name = gateway_name
                db_record.status = "GATEWAY_PENDING"
                await db.commit()
                success = True
                break
            else:
                logger.warn(
                    "Gateway initiation failed, recording failure metric and trying next candidate",
                    gateway=gateway_name,
                    error=res.get("error"),
                    latency=res["latency"]
                )
                await record_gateway_metric(gateway_name, success=False, latency=res["latency"])
                
        if not success:
            logger.error("All eligible gateways failed to initiate transaction. Transitioning to FAILED.", transaction_id=transaction_id)
            db_record.status = "FAILED"
            db_record.response_payload = {"error": "All routing gateways failed initiation"}
            await db.commit()
            
            # Release Redis lock
            await redis_client.delete(f"lock:payment:{transaction_id}")

# Startup event
@app.on_event("startup")
async def startup_event():
    logger.info("Starting up Mini-Juspay Smart Router API. Initializing DB.")
    await init_db()

# Serve Frontend Index
@app.get("/")
async def read_index():
    return FileResponse("index.html")

# Get Realtime Gateways Status
@app.get("/api/v1/gateways/status")
async def get_gateways_status():
    from routing import GATEWAYS, get_circuit_breaker_state, get_gateway_routing_score
    status_list = []
    for g in GATEWAYS:
        state = await get_circuit_breaker_state(g)
        success_rate, avg_latency, score = await get_gateway_routing_score(g)
        
        # Chaos configuration parameters
        latency_ms_str = await redis_client.get(f"chaos:latency:{g}") or "0"
        outage = await redis_client.get(f"chaos:outage:{g}") or "false"
        corrupt = await redis_client.get(f"chaos:corrupt:{g}") or "false"
        
        status_list.append({
            "name": g.upper().replace("_", " "),
            "id": g,
            "state": state,
            "score": round(score, 4),
            "success_rate": round(success_rate * 100, 2),
            "avg_latency_ms": round(avg_latency * 1000, 2),
            "chaos": {
                "latency_ms": int(latency_ms_str),
                "outage": outage == "true",
                "corrupt": corrupt == "true"
            }
        })
    return status_list

# Get recent transactions in the ledger
@app.get("/api/v1/payments/transactions")
async def get_payments_transactions(db: AsyncSession = Depends(get_db)):
    from sqlalchemy import select, desc
    stmt = select(PaymentLedger).order_by(desc(PaymentLedger.created_at)).limit(50)
    result = await db.execute(stmt)
    records = result.scalars().all()
    
    return [
        {
            "id": r.id,
            "transaction_id": r.transaction_id,
            "merchant_id": r.merchant_id,
            "amount": float(r.amount),
            "currency": r.currency,
            "payment_method": r.payment_method,
            "idempotency_key": r.idempotency_key,
            "status": r.status,
            "gateway_name": r.gateway_name.upper().replace("_", " ") if r.gateway_name else None,
            "created_at": r.created_at.isoformat()
        } for r in records
    ]

# Core Payment Initiation Endpoint
@app.post("/api/v1/payments/initiate", status_code=202)
async def initiate_payment(
    payload: PaymentInitiateRequest,
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db)
):
    structlog.contextvars.bind_contextvars(transaction_id=payload.transaction_id)
    logger.info("Received payment initiation request", merchant_id=payload.merchant_id, amount=payload.amount)
    
    # 1. Idempotency Check
    from sqlalchemy import select
    stmt = select(PaymentLedger).where(PaymentLedger.idempotency_key == payload.idempotency_key)
    result = await db.execute(stmt)
    existing_ledger = result.scalar_one_or_none()
    
    if existing_ledger:
        logger.info("Idempotency key matched existing transaction", idempotency_key=payload.idempotency_key, status=existing_ledger.status)
        if existing_ledger.status in ["SUCCESS", "FAILED"]:
            return JSONResponse(
                status_code=200,
                content={
                    "transaction_id": existing_ledger.transaction_id,
                    "status": existing_ledger.status,
                    "gateway_name": existing_ledger.gateway_name,
                    "response_payload": existing_ledger.response_payload,
                    "is_idempotent_response": True
                }
            )
        else:
            return JSONResponse(
                status_code=202,
                content={
                    "transaction_id": existing_ledger.transaction_id,
                    "status": existing_ledger.status,
                    "gateway_name": existing_ledger.gateway_name,
                    "is_idempotent_response": True
                }
            )
            
    # 2. Acquire Redis Lock (TTL: 10s)
    lock_key = f"lock:payment:{payload.transaction_id}"
    acquired = await redis_client.set(lock_key, "locked", ex=10, nx=True)
    if not acquired:
        logger.warn("Could not acquire lock, request already in progress", transaction_id=payload.transaction_id)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Concurrent request in progress for this transaction ID. Please retry shortly."
        )
        
    try:
        # 3. Insert initial state as PAYMENT_INITIATED in DB
        new_ledger = PaymentLedger(
            transaction_id=payload.transaction_id,
            merchant_id=payload.merchant_id,
            amount=payload.amount,
            currency=payload.currency,
            payment_method=payload.payment_method,
            idempotency_key=payload.idempotency_key,
            status="PAYMENT_INITIATED"
        )
        db.add(new_ledger)
        await db.flush()
        
        # 4. Evaluate Smart Routing Candidates
        eligible_gateways = await get_eligible_gateways()
        if not eligible_gateways:
            logger.error("No healthy gateways available (all circuit breakers tripped)")
            new_ledger.status = "FAILED"
            new_ledger.response_payload = {"error": "No healthy routing gateways available"}
            await db.commit()
            await redis_client.delete(lock_key)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="No online payment gateways are currently available. Please try again later."
            )
            
        chosen_gateway, _, _ = eligible_gateways[0]
        logger.info("Selected gateway for routing", gateway=chosen_gateway)
        
        new_ledger.gateway_name = chosen_gateway
        new_ledger.status = "GATEWAY_PENDING"
        await db.commit()
        
        # 5. Dispatch background execution task
        background_tasks.add_task(
            initiate_gateway_call_task,
            transaction_id=payload.transaction_id,
            eligible_gateways=eligible_gateways,
            payload=payload.model_dump()
        )
        
        return {
            "transaction_id": payload.transaction_id,
            "status": "GATEWAY_PENDING",
            "gateway_name": chosen_gateway
        }
        
    except Exception as e:
        logger.error("Error occurred during payment processing, releasing lock", error=str(e))
        await redis_client.delete(lock_key)
        raise

# Webhook Settlement Endpoint
@app.post("/api/v1/webhooks/{gateway_name}")
async def gateway_webhook(
    gateway_name: str,
    payload: WebhookPayload,
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    structlog.contextvars.bind_contextvars(transaction_id=payload.transaction_id)
    logger.info("Received gateway webhook", gateway=gateway_name, status=payload.status)
    
    # Validate Signature
    signature_header = request.headers.get("X-Gateway-Signature")
    if not signature_header:
        logger.warn("Webhook signature missing", gateway=gateway_name)
        raise HTTPException(status_code=401, detail="X-Gateway-Signature header missing")
        
    expected_sig = hmac.new(
        WEBHOOK_SECRET.encode(),
        f"{gateway_name}:{payload.transaction_id}:{payload.status}".encode(),
        hashlib.sha256
    ).hexdigest()
    
    if not hmac.compare_digest(signature_header, expected_sig):
        logger.warn("Webhook signature mismatch", gateway=gateway_name)
        raise HTTPException(status_code=401, detail="Invalid signature")
        
    from sqlalchemy import select
    stmt = select(PaymentLedger).where(PaymentLedger.transaction_id == payload.transaction_id)
    result = await db.execute(stmt)
    ledger_record = result.scalar_one_or_none()
    
    if not ledger_record:
        logger.error("Transaction not found for webhook", transaction_id=payload.transaction_id)
        raise HTTPException(status_code=404, detail="Transaction not found")
        
    if ledger_record.status in ["SUCCESS", "FAILED"]:
        logger.info("Webhook already processed (idempotent return)", transaction_id=payload.transaction_id, current_status=ledger_record.status)
        await redis_client.delete(f"lock:payment:{payload.transaction_id}")
        return {"status": "processed", "message": "Transaction already finalized"}
        
    # Transition status to final state
    old_status = ledger_record.status
    ledger_record.status = payload.status
    ledger_record.response_payload = {"webhook_received": payload.model_dump()}
    await db.commit()
    
    # Calculate latency
    import datetime
    now = datetime.datetime.utcnow()
    latency_delta = now - ledger_record.created_at
    latency_seconds = latency_delta.total_seconds()
    
    logger.info(
        "Finalizing transaction status from webhook",
        old_status=old_status,
        new_status=payload.status,
        latency_seconds=latency_seconds
    )
    
    # Record success/failure and latency in Redis metrics for routing
    success = (payload.status == "SUCCESS")
    await record_gateway_metric(gateway_name, success=success, latency=latency_seconds)
    
    # Safely release Redis lock
    await redis_client.delete(f"lock:payment:{payload.transaction_id}")
    
    return {"status": "processed"}

# ----------------- DOWNSTREAM MOCK GATEWAY SIMULATORS -----------------

async def simulate_gateway_settlement(gateway_name: str, transaction_id: str, amount: float, currency: str):
    await asyncio.sleep(2.0)
    
    # Simulate a 90% success rate under normal conditions
    status_choice = "SUCCESS" if random.random() < 0.90 else "FAILED"
    
    message = f"{gateway_name}:{transaction_id}:{status_choice}"
    sig = hmac.new(WEBHOOK_SECRET.encode(), message.encode(), hashlib.sha256).hexdigest()
    
    webhook_url = f"{os.getenv('WEBHOOK_BASE_URL', 'http://web:8000')}/api/v1/webhooks/{gateway_name}"
    
    payload = {
        "transaction_id": transaction_id,
        "status": status_choice,
        "amount": amount,
        "currency": currency
    }
    
    headers = {
        "X-Gateway-Signature": sig,
        "Content-Type": "application/json"
    }
    
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            logger.info("Mock Gateway firing webhook", gateway=gateway_name, transaction_id=transaction_id, status=status_choice)
            response = await client.post(webhook_url, json=payload, headers=headers)
            logger.info("Mock Gateway webhook response received", gateway=gateway_name, status_code=response.status_code)
        except Exception as e:
            logger.error("Mock Gateway failed to deliver webhook", gateway=gateway_name, error=str(e))

@app.post("/mock/gateway/{gateway_name}/process")
async def mock_gateway_process(
    gateway_name: str,
    request: Request,
    background_tasks: BackgroundTasks
):
    structlog.contextvars.bind_contextvars(gateway=gateway_name)
    
    # 1. Outage Check
    outage = await redis_client.get(f"chaos:outage:{gateway_name}")
    if outage == "true":
        logger.warn("Mock Gateway: Outage simulation active, returning 504", gateway=gateway_name)
        return JSONResponse(status_code=504, content={"error": "Gateway Timeout (Simulated)"})
        
    # 2. Latency Check
    latency_ms_str = await redis_client.get(f"chaos:latency:{gateway_name}")
    if latency_ms_str:
        latency_ms = int(latency_ms_str)
        if latency_ms > 0:
            logger.info("Mock Gateway: Latency simulation active, sleeping", gateway=gateway_name, delay_ms=latency_ms)
            await asyncio.sleep(latency_ms / 1000.0)
            
    # 3. Payload Corruption check
    try:
        body = await request.json()
    except Exception:
        logger.warn("Mock Gateway: Empty body or bad JSON format", gateway=gateway_name)
        return JSONResponse(status_code=422, content={"error": "Unprocessable Entity"})
        
    if "transaction_id" not in body or "amount" not in body or "currency" not in body or "payment_method" not in body:
        logger.warn("Mock Gateway: Schema validation failed (corrupted payload)", gateway=gateway_name, payload_received=body)
        return JSONResponse(status_code=422, content={"error": "Unprocessable Entity (Missing required fields)"})
        
    logger.info("Mock Gateway accepted transaction for async processing", gateway=gateway_name, transaction_id=body["transaction_id"])
    
    background_tasks.add_task(
        simulate_gateway_settlement,
        gateway_name=gateway_name,
        transaction_id=body["transaction_id"],
        amount=body["amount"],
        currency=body["currency"]
    )
    
    return {"status": "ACCEPTED", "transaction_id": body["transaction_id"]}

# Include Chaos APIRouter
app.include_router(chaos_router)
