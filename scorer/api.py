"""Synchronous scoring API (spec §7).  uvicorn scorer.api:app --port 8000"""

from __future__ import annotations

import os
import time
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from featurelib.schema import ValidationError, validate
from scorer.app_state import build_scorer
from stream.feature_store import RedisFeatureStore

app = FastAPI(title="sentinel-stream scorer")
_state: dict[str, Any] = {}


@app.on_event("startup")
def _startup() -> None:
    _state["scorer"] = build_scorer()
    _state["store"] = RedisFeatureStore(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/ready")
def ready() -> dict[str, Any]:
    redis_ok = _state["store"].ping()
    model = _state["scorer"].champion.version
    if not redis_ok:
        raise HTTPException(503, {"redis": False, "model_version": model})
    return {"redis": True, "model_version": model}


@app.post("/score")
def score(txn: dict[str, Any]) -> dict[str, Any]:
    t0 = time.perf_counter()
    txn.setdefault("ingest_time", int(time.time() * 1000))
    try:
        validate(txn, "transaction")
    except ValidationError as e:
        raise HTTPException(422, str(e)) from e
    try:
        snaps = _state["store"].fetch_many([txn])
    except Exception:
        snaps = None
    d = _state["scorer"].score_batch([txn], snaps)[0]
    return {
        "score": d["score"],
        "action": d["action"],
        "rules_fired": d["rules_fired"],
        "model_version": d["model_version"],
        "degraded": d["degraded"],
        "latency_ms": round((time.perf_counter() - t0) * 1000, 3),
    }


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/admin/reload-model")
def reload_model() -> dict[str, str]:
    _state["scorer"] = build_scorer()  # MLflow registry polling lands in week 5
    return {"model_version": _state["scorer"].champion.version}


@app.get("/explain/{trans_num}")
def explain(trans_num: str) -> None:
    raise HTTPException(501, "SHAP explanations land with the trained model (week 5)")
