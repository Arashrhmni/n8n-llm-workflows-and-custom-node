"""
DataQual Microservice
FastAPI service called by n8n workflows and the custom DataQual node.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import uuid
from collections import deque
from datetime import datetime
from statistics import mean, stdev
from typing import Any

from anthropic import Anthropic
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(title="DataQual Microservice", version="1.1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

client = Anthropic()
DB_PATH = os.getenv("DATAQUAL_DB_PATH", "microservice.db")
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "http://localhost:8001").rstrip("/")
EXPECTED_API_KEY = os.getenv("X_API_KEY")


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _init_db() -> None:
    conn = _db()
    conn.execute(
        """CREATE TABLE IF NOT EXISTS reports (
        id TEXT PRIMARY KEY, period TEXT, generated_at TEXT,
        stats TEXT, flags TEXT, report_markdown TEXT, slack_summary TEXT
    )"""
    )
    conn.commit()
    conn.close()


_init_db()

_latency_history: dict[str, deque[float]] = {}
_WINDOW = 60


class ProbeResult(BaseModel):
    service: str
    url: str
    timestamp: str
    status_code: int
    latency_ms: float
    threshold_ms: float
    expected_status: int
    is_up: bool
    is_slow: bool
    error: str | None = None


class AnomalyResponse(BaseModel):
    anomaly: bool
    reason: str | None = None
    z_score: float | None = None
    is_up: bool
    is_slow: bool
    service: str


class RecordPayload(BaseModel):
    record_id: str
    record: dict[str, Any]
    language: str = "en_de"
    model: str | None = None
    flag_threshold: float = 0.4


class BulkPayload(BaseModel):
    records: list[dict[str, Any]]
    language: str = "en_de"
    model: str | None = None
    flag_threshold: float = 0.4


class ReportRequest(BaseModel):
    stats: dict[str, Any] | str
    flags: list[dict[str, Any]] | str = Field(default_factory=list)
    period: str = "last_24h"
    model: str | None = None


def _ensure_api_key(x_api_key: str | None) -> None:
    if EXPECTED_API_KEY and x_api_key != EXPECTED_API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API key")


def _normalize_json_input(value: Any, fallback: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except Exception:
            return fallback
    return value


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": "dataqual-microservice", "ts": datetime.utcnow().isoformat()}


@app.post("/analyze", response_model=AnomalyResponse)
def analyze(probe: ProbeResult, x_api_key: str | None = Header(default=None)) -> AnomalyResponse:
    _ensure_api_key(x_api_key)

    hist = _latency_history.setdefault(probe.service, deque(maxlen=_WINDOW))
    prior_hist = list(hist)

    anomaly = False
    reason: str | None = None
    z_score: float | None = None

    if not probe.is_up:
        anomaly = True
        reason = f"Endpoint returned HTTP {probe.status_code}, expected {probe.expected_status}"
    elif len(prior_hist) >= 5:
        mu = mean(prior_hist)
        sd = stdev(prior_hist) if len(prior_hist) > 1 else 0
        if sd > 0:
            z = (probe.latency_ms - mu) / sd
            z_score = round(z, 3)
            if z > 3.0:
                anomaly = True
                reason = f"Latency {probe.latency_ms:.0f}ms is {z:.1f}σ above historical mean ({mu:.0f}ms)"
        elif probe.is_slow:
            anomaly = True
            reason = f"Latency {probe.latency_ms:.0f}ms exceeded threshold {probe.threshold_ms:.0f}ms"
    elif probe.is_slow:
        anomaly = True
        reason = f"Latency {probe.latency_ms:.0f}ms exceeded threshold {probe.threshold_ms:.0f}ms"

    hist.append(probe.latency_ms)

    return AnomalyResponse(
        anomaly=anomaly,
        reason=reason,
        z_score=z_score,
        is_up=probe.is_up,
        is_slow=probe.is_slow,
        service=probe.service,
    )


@app.post("/enrich")
def enrich_record(payload: RecordPayload, x_api_key: str | None = Header(default=None)) -> dict:
    _ensure_api_key(x_api_key)
    result = _call_llm_enrich(payload.record, payload.language, payload.model)
    return {"record_id": payload.record_id, **result}


@app.post("/score")
def score_record(payload: RecordPayload, x_api_key: str | None = Header(default=None)) -> dict:
    _ensure_api_key(x_api_key)
    result = _call_llm_score(payload.record, payload.flag_threshold, payload.model)
    return {"record_id": payload.record_id, **result}


@app.post("/enrich-and-score")
def enrich_and_score(payload: RecordPayload, x_api_key: str | None = Header(default=None)) -> dict:
    _ensure_api_key(x_api_key)
    enriched = _call_llm_enrich(payload.record, payload.language, payload.model)
    merged = {**payload.record, **enriched}
    scored = _call_llm_score(merged, payload.flag_threshold, payload.model)
    return {"record_id": payload.record_id, **enriched, **scored}


@app.post("/bulk/enrich-and-score")
def bulk_enrich_and_score(payload: BulkPayload, x_api_key: str | None = Header(default=None)) -> dict:
    _ensure_api_key(x_api_key)
    results = []
    failed = 0
    for rec in payload.records:
        try:
            rid = str(rec.get("id", uuid.uuid4()))
            enriched = _call_llm_enrich(rec, payload.language, payload.model)
            merged = {**rec, **enriched}
            scored = _call_llm_score(merged, payload.flag_threshold, payload.model)
            results.append({"record_id": rid, **enriched, **scored})
        except Exception as e:
            failed += 1
            results.append({"record_id": str(rec.get("id", "?")), "error": str(e)})
    return {"processed": len(results) - failed, "failed": failed, "results": results}


@app.post("/reports/generate")
def generate_report(req: ReportRequest, x_api_key: str | None = Header(default=None)) -> dict:
    _ensure_api_key(x_api_key)

    report_id = str(uuid.uuid4())
    now = datetime.utcnow().isoformat()
    stats = _normalize_json_input(req.stats, {})
    flags = _normalize_json_input(req.flags, [])

    prompt = f"""You are a data quality analyst. Write a concise quality digest report.

Period: {req.period}
Stats: {json.dumps(stats, indent=2)}
Top flags: {json.dumps(flags, indent=2)}

Return ONLY a JSON object with these fields (no markdown fences):
{{
  "report_markdown": "# Quality Digest\n...",
  "slack_summary": "..."
}}"""

    response = client.messages.create(
        model=req.model or "claude-sonnet-4-20250514",
        max_tokens=1000,
        messages=[{"role": "user", "content": prompt}],
    )
    parsed = _parse_json(response.content[0].text)

    conn = _db()
    conn.execute(
        "INSERT INTO reports (id, period, generated_at, stats, flags, report_markdown, slack_summary) VALUES (?,?,?,?,?,?,?)",
        (
            report_id,
            req.period,
            now,
            json.dumps(stats),
            json.dumps(flags),
            parsed.get("report_markdown", ""),
            parsed.get("slack_summary", ""),
        ),
    )
    conn.commit()
    conn.close()

    return {
        "report_id": report_id,
        "generated_at": now,
        "report_markdown": parsed.get("report_markdown", ""),
        "slack_summary": parsed.get("slack_summary", ""),
        "report_url": f"{PUBLIC_BASE_URL}/reports/{report_id}",
    }


@app.get("/reports/{report_id}")
def get_report(report_id: str) -> dict:
    conn = _db()
    row = conn.execute("SELECT * FROM reports WHERE id = ?", (report_id,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Report not found")
    d = dict(row)
    d["stats"] = json.loads(d["stats"])
    d["flags"] = json.loads(d["flags"])
    return d


def _call_llm_enrich(record: dict, language: str, model: str | None) -> dict:
    langs = {
        "en_de": "English AND German",
        "en": "English only",
        "de": "German only",
    }.get(language, "English AND German")

    prompt = f"""You are a product data enrichment assistant. Fill missing fields for this record.
Generate descriptions in: {langs}.
Return ONLY a JSON object:
{{
  "category": "...",
  "description_en": "...",
  "description_de": "...",
  "tags": "tag1, tag2, tag3"
}}

Record: {json.dumps(record)}"""

    resp = client.messages.create(
        model=model or "claude-sonnet-4-20250514",
        max_tokens=600,
        messages=[{"role": "user", "content": prompt}],
    )
    return _parse_json(resp.content[0].text)



def _call_llm_score(record: dict, threshold: float, model: str | None) -> dict:
    prompt = f"""You are a data quality scorer. Analyze this record and return ONLY a JSON object:
{{
  "quality_score": 0.85,
  "quality_flags": []
}}

Flag "low_quality" if quality_score < {threshold}.

Record: {json.dumps(record)}"""

    resp = client.messages.create(
        model=model or "claude-sonnet-4-20250514",
        max_tokens=200,
        messages=[{"role": "user", "content": prompt}],
    )
    return _parse_json(resp.content[0].text)



def _parse_json(raw: str) -> dict:
    clean = re.sub(r"```(?:json)?|```", "", raw).strip()
    try:
        return json.loads(clean)
    except Exception:
        return {"_parse_error": True, "_raw": raw}
