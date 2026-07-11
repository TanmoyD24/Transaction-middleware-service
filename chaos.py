from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from routing import redis_client
import structlog

logger = structlog.get_logger()
router = APIRouter(prefix="/api/v1/chaos", tags=["Chaos Framework"])

class LatencyChaosRequest(BaseModel):
    gateway_name: str
    latency_ms: int = Field(..., ge=0, le=8000)

class OutageChaosRequest(BaseModel):
    gateway_name: str
    enabled: bool

class CorruptPayloadChaosRequest(BaseModel):
    gateway_name: str
    enabled: bool

def normalize_gateway_name(name: str) -> str:
    name_clean = name.lower().replace(" ", "_")
    if name_clean not in ["gateway_a", "gateway_b", "gateway_c"]:
        raise HTTPException(status_code=400, detail="Invalid gateway name. Must be Gateway A, Gateway B, or Gateway C.")
    return name_clean

@router.post("/simulate-latency")
async def simulate_latency(payload: LatencyChaosRequest):
    g_name = normalize_gateway_name(payload.gateway_name)
    await redis_client.set(f"chaos:latency:{g_name}", str(payload.latency_ms))
    logger.info("Chaos simulation configured: latency delay set", gateway=g_name, latency_ms=payload.latency_ms)
    return {"status": "success", "message": f"Latency of {payload.latency_ms}ms configured for {g_name}"}

@router.post("/simulate-outage")
async def simulate_outage(payload: OutageChaosRequest):
    g_name = normalize_gateway_name(payload.gateway_name)
    val = "true" if payload.enabled else "false"
    await redis_client.set(f"chaos:outage:{g_name}", val)
    logger.info("Chaos simulation configured: outage status changed", gateway=g_name, enabled=payload.enabled)
    return {"status": "success", "message": f"Outage simulation set to {payload.enabled} for {g_name}"}

@router.post("/corrupt-payload")
async def corrupt_payload(payload: CorruptPayloadChaosRequest):
    g_name = normalize_gateway_name(payload.gateway_name)
    val = "true" if payload.enabled else "false"
    await redis_client.set(f"chaos:corrupt:{g_name}", val)
    logger.info("Chaos simulation configured: payload corruption status changed", gateway=g_name, enabled=payload.enabled)
    return {"status": "success", "message": f"Payload corruption set to {payload.enabled} for {g_name}"}
