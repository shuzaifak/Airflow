"""Reusable transformation helpers for the APOD pipeline."""
from __future__ import annotations

from typing import Any, Dict, Mapping

import pandas as pd


def transform_apod_payload(payload: Mapping[str, Any]) -> Dict[str, Any]:
    """Collapse the raw API payload into the minimal record we persist."""
    if not payload:
        raise ValueError("Empty NASA APOD payload; cannot transform")

    apod_date = payload.get("date")
    if not apod_date:
        raise ValueError("NASA APOD payload is missing 'date'")

    parsed_date = pd.to_datetime(apod_date).date()
    record: Dict[str, Any] = {
        "apod_date": parsed_date.isoformat(),
        "title": payload.get("title", ""),
        "media_type": payload.get("media_type"),
        "url": payload.get("url"),
        "hdurl": payload.get("hdurl"),
        "explanation": payload.get("explanation", ""),
        "service_version": payload.get("service_version"),
    }
    return record


def record_to_dataframe(record: Mapping[str, Any]) -> pd.DataFrame:
    """Create a single-row dataframe from the normalized record."""
    if "apod_date" not in record:
        raise KeyError("record_to_dataframe expects an 'apod_date' field")
    df = pd.DataFrame([record])
    df["apod_date"] = pd.to_datetime(df["apod_date"]).dt.date.astype(str)
    return df
