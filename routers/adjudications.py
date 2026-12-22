"""Adjudication summaries: LLM case summaries side by side with the original compendium text.

Data comes from the PCI-adjudication-summary project (robust_pipeline.py + topic-modelling/code.py),
copied into data/adjudications/.
"""
import csv
import json
from functools import cache
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query

router = APIRouter(prefix="/adjudications", tags=["Adjudication Summaries"])

DATA_DIR = Path(__file__).resolve().parent.parent / "data" / "adjudications"
MODELS = {"default": "summaries_default.jsonl", "gemma": "summaries_gemma.jsonl"}


@cache
def _ground_truth() -> dict:
    with open(DATA_DIR / "ground_truth.json", encoding="utf-8") as f:
        return {r["Primary Key"]: r for r in json.load(f) if r.get("Primary Key")}


@cache
def _summaries(model: str) -> dict:
    out = {}
    with open(DATA_DIR / MODELS[model], encoding="utf-8") as f:
        for line in f:
            if line.strip():
                r = json.loads(line)
                if r.get("Primary Key"):
                    out[r["Primary Key"]] = r
    return out


@cache
def _topics() -> dict:
    with open(DATA_DIR / "topics.csv", encoding="utf-8") as f:
        return {r["Primary Key"]: r for r in csv.DictReader(f)}


def _year(key: str) -> str:
    # Keys look like AR-0607-ATP-...: compendium year 2006-07
    code = key.split("-")[1] if key.count("-") >= 1 else ""
    return f"20{code[:2]}-{code[2:]}" if len(code) == 4 and code.isdigit() else "Unknown"


def _check_model(model: str):
    if model not in MODELS:
        raise HTTPException(status_code=400, detail=f"model must be one of {list(MODELS)}")


@router.get("")
def list_cases(model: str = Query("default")):
    """Cases that have both a summary (for this model) and the original text."""
    _check_model(model)
    gt, topics = _ground_truth(), _topics()
    cases = []
    for key, s in _summaries(model).items():
        g = gt.get(key)
        if not g:
            continue
        s1a = s.get("Stage1A_Raw") or {}
        cases.append({
            "key": key,
            "complaint_type": g.get("Complaint Type") or "Unknown",
            "category": g.get("Category") or "",
            "year": _year(key),
            "topic": (topics.get(key) or {}).get("Topic_Label") or None,
            "complainant": s1a.get("complainant") or "",
            "complainee": s1a.get("complainee") or "",
        })
    return {"model": model, "total_ground_truth": len(gt), "cases": cases}


@router.get("/{key}")
def get_case(key: str, model: str = Query("default")):
    _check_model(model)
    g, s = _ground_truth().get(key), _summaries(model).get(key)
    if not g or not s:
        raise HTTPException(status_code=404, detail="Case not found for this model")
    t = _topics().get(key)
    return {
        "key": key,
        "complaint_type": g.get("Complaint Type"),
        "category": g.get("Category"),
        "year": _year(key),
        "case_details": g.get("Case Details") or "",
        "summary": s,
        "topic": {
            "label": t["Topic_Label"],
            "description": t["Topic_Description"],
            "score": float(t["Dominant_Topic_Score"] or 0),
            "keywords": t["Characteristic_Keywords"],
        } if t else None,
    }
