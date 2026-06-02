"""
Production timeline advisor — structured outputs + clear wording.

Core logic stays deterministic (machine minutes, efficiency, material leads).
Optional: set OPENAI_API_KEY to polish headline/summary/bullets (ADVISOR_LLM_MODEL, default gpt-4o-mini).
All narrative copy is returned in glossary_entries for the UI (nothing shown outside "What these terms mean").
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional


ADVISOR_VERSION = "2.2"

GLOSSARY = {
    "work_day": (
        "Shop-floor capacity day: your configured hours-per-day of production, "
        "before we stretch across weekends."
    ),
    "calendar_day": (
        "A day on the calendar. We convert stacked work days into more calendar days "
        "when the factory week is shorter than 7 days (e.g. 5-day week → weekends add time)."
    ),
    "shop_floor_clear": (
        "When the slowest line (door / frame / arch) is expected to be free for a new run, "
        "including current work and the queue, adjusted for recent line efficiency."
    ),
    "supply_ready": (
        "When the slowest material in scope is expected to be on site. Counted as calendar days "
        "from your material lead settings."
    ),
    "new_order_start": (
        "The later of shop-floor clear and supply ready — you cannot start until both are satisfied."
    ),
    "new_order_finish": (
        "Start date plus the time to build quantity N on all three lines; completion follows the "
        "slowest line (bottleneck across lines)."
    ),
}


def _reference_quantity_note(basis: Optional[str], qty: int) -> str:
    if basis == "max_queued":
        return (
            f"New-order finish uses the largest quantity among queued or staged jobs ({qty}), "
            "matching the planner when that queue drives the forecast."
        )
    if basis == "query":
        return f"New-order finish uses the quantity from the predictions request ({qty})."
    if basis == "planner_form":
        return f"Based on the New Job form you analyzed (quantity {qty} and selected materials)."
    return f"Reference build quantity for finish math: {qty}."


def _build_glossary_entries(
    *,
    headline: str,
    summary: str,
    bullets: List[str],
    reference_quantity: int,
    reference_quantity_basis: Optional[str] = None,
    llm_model: Optional[str] = None,
    llm_error: Optional[str] = None,
) -> List[Dict[str, str]]:
    """Ordered entries shown only inside the UI section 'What these terms mean'."""
    entries: List[Dict[str, str]] = []
    if headline:
        entries.append({"title": "Forecast", "text": headline})
    if summary:
        entries.append({"title": "Summary", "text": summary})
    for bullet in bullets:
        if bullet:
            entries.append({"title": "Detail", "text": bullet})
    ref_note = _reference_quantity_note(reference_quantity_basis, reference_quantity)
    if ref_note:
        entries.append({"title": "Reference quantity", "text": ref_note})
    for key, text in GLOSSARY.items():
        entries.append({"title": key.replace("_", " "), "text": text})
    if llm_model:
        entries.append({"title": "Wording", "text": f"Wording refined with {llm_model}."})
    if llm_error:
        entries.append(
            {
                "title": "Wording",
                "text": f"Optional wording polish skipped ({llm_error}).",
            }
        )
    return entries


def build_global_advisor(
    *,
    has_active_material: bool,
    bottleneck_material: str,
    production_clear_work_days: int,
    production_clear_calendar_days: int,
    material_ready_calendar_days: int,
    start_calendar_days: int,
    finish_calendar_days: int,
    processing_calendar_days: int,
    reference_quantity: int,
    work_hours_per_day: float,
    factory_efficiency_pct: float,
    shop_floor_bottleneck_line: str,
    line_total_mins: Dict[str, float],
    bottleneck_remaining_mins: float,
    shop_fully_idle: bool = False,
    reference_quantity_basis: Optional[str] = None,
) -> Dict[str, Any]:
    """Build structured copy for GET /api/predictions."""
    mat = material_ready_calendar_days
    shop_cal = production_clear_calendar_days
    shop_work = production_clear_work_days
    slack = mat - shop_cal if has_active_material else 0

    if not has_active_material:
        binding = "shop_floor"
        eff_txt = (
            "No completed batches in history yet — the model uses 100% baseline speed (efficiency is not 0%)."
            if factory_efficiency_pct <= 0
            else f"Recent factory efficiency from batch history: {factory_efficiency_pct:.0f}% (scales machine minutes)."
        )
        if shop_fully_idle:
            headline = "Shop is idle — nothing in the queue for this forecast"
            summary = (
                "There is no modeled backlog on any line and no material lead on jobs, "
                "so the floor is free now. Start and finish both read 0 calendar days for this summary."
            )
            bullets = [
                "All lines show no remaining load in the forecast window (door, frame, arch).",
                "Shop-floor clear: now (0 calendar days).",
                f"Reference quantity for future finish math when you add work: {reference_quantity} unit(s).",
                eff_txt,
            ]
        else:
            headline = "Shop floor is the only gate — no material lead in the data"
            summary = (
                f"No material lead times were attached to active or queued jobs, so we only model the shop floor. "
                f"The slowest line ({shop_floor_bottleneck_line}) clears in about "
                f"{shop_cal} calendar days ({shop_work} work days at {work_hours_per_day:g} h/day). "
                f"That is when a new run can realistically start."
            )
            bullets = [
                f"Slowest line right now: {shop_floor_bottleneck_line} (bottleneck among door, frame, arch).",
                f"Shop-floor clear: about {shop_cal} calendar days (~{shop_work} work days).",
                f"Reference build size for “new order finish”: {reference_quantity} unit(s).",
                eff_txt,
            ]
        case = "Ready for production"
    elif mat > shop_cal:
        binding = "supply"
        headline = "Supply is slower than the shop floor — material is the gate"
        summary = (
            f"The longest material lead we see is about {mat} calendar days "
            f"({bottleneck_material or 'configured material'}). "
            f"The shop floor would be free sooner — about {shop_cal} calendar days "
            f"({shop_work} work days). "
            f"A new order therefore starts around {start_calendar_days} calendar days from now "
            f"(the later of the two)."
        )
        bullets = [
            f"Supply ready (calendar): about {mat} days — bottleneck item: {bottleneck_material}.",
            f"Shop-floor clear (calendar): about {shop_cal} days ({shop_work} work days).",
            f"Extra wait because of supply vs shop floor: about {slack} calendar days.",
            f"After start, processing for quantity {reference_quantity} adds about {processing_calendar_days} calendar days → finish about {finish_calendar_days}.",
        ]
        case = "Material NOT arrived"
    else:
        binding = "shop_floor"
        headline = "Shop floor is the gate — materials look ready in time"
        summary = (
            f"Materials for the worst-case item look ready within {mat} calendar days, "
            f"before or when the shop floor clears ({shop_cal} calendar days, {shop_work} work days). "
            f"Start tracks the shop floor at about {start_calendar_days} calendar days, "
            f"then processing adds about {processing_calendar_days} → finish about {finish_calendar_days}."
        )
        bullets = [
            f"Supply ready (calendar): about {mat} days (watch: {bottleneck_material}).",
            f"Shop-floor clear (calendar): about {shop_cal} days — bottleneck line {shop_floor_bottleneck_line}.",
            f"Reference build quantity for finish math: {reference_quantity}.",
            (
                f"Factory efficiency factor from history: {factory_efficiency_pct:.0f}%."
                if factory_efficiency_pct > 0
                else "No batch history yet — model uses 100% baseline speed."
            ),
        ]
        case = "Material arrived early"

    decision = f"{headline}. {summary}"
    glossary_entries = _build_glossary_entries(
        headline=headline,
        summary=summary,
        bullets=bullets,
        reference_quantity=reference_quantity,
        reference_quantity_basis=reference_quantity_basis,
    )

    return {
        "version": ADVISOR_VERSION,
        "glossary": GLOSSARY,
        "glossary_entries": glossary_entries,
        "binding": binding,
        "headline": headline,
        "summary": summary,
        "bullets": bullets,
        "case": case,
        "decision": decision,
        "labels": {
            "shop_floor_clear_work_days": shop_work,
            "shop_floor_clear_calendar_days": shop_cal,
            "supply_ready_calendar_days": mat if has_active_material else None,
            "new_order_start_calendar_days": start_calendar_days,
            "new_order_finish_calendar_days": finish_calendar_days,
            "processing_calendar_days": processing_calendar_days,
            "reference_quantity": reference_quantity,
            "shop_floor_bottleneck_line": shop_floor_bottleneck_line,
            "bottleneck_remaining_minutes": round(bottleneck_remaining_mins, 1),
            "line_load_minutes": {k: round(v, 1) for k, v in line_total_mins.items()},
        },
    }


def build_job_advisor(
    *,
    line: str,
    quantity: int,
    material_names: List[str],
    has_material_lead: bool,
    bottleneck_material: str,
    production_clear_work_days: int,
    production_clear_calendar_days: int,
    material_ready_calendar_days: int,
    start_calendar_days: int,
    finish_calendar_days: int,
    processing_calendar_days: int,
    shop_floor_bottleneck_line: str,
    shop_fully_idle: bool = False,
) -> Dict[str, Any]:
    """Structured copy for POST /api/analyze-job (single planned job)."""
    mats = ", ".join(material_names) if material_names else "none listed"
    shop_cal = production_clear_calendar_days
    shop_work = production_clear_work_days
    mat = material_ready_calendar_days

    if not has_material_lead or mat <= 0:
        binding = "shop_floor"
        if shop_fully_idle:
            headline = "Planner: shop is idle in this preview"
            summary = (
                "No backlog and no material lead in this draft — start and finish both read 0 calendar days. "
                "When you add quantity and materials, dates will move off zero."
            )
            bullets = [
                f"Line (routing): {line}; quantity: {quantity}.",
                "Shop-floor clear: now (0 calendar days).",
                f"Materials in draft: {mats}.",
            ]
        else:
            headline = "Planner: shop floor timing only (no material lead in this draft)"
            summary = (
                f"We assume line {line} for routing. The slowest line across the shop clears in about "
                f"{shop_cal} calendar days ({shop_work} work days). "
                f"With quantity {quantity} across machines, finish about {finish_calendar_days} calendar days from today "
                f"after weekend expansion."
            )
            bullets = [
                f"Draft materials: {mats}.",
                f"Bottleneck line for current load: {shop_floor_bottleneck_line}.",
                f"Shop-floor clear: about {shop_cal} cal. days; new order finish (this qty): about {finish_calendar_days} cal. days.",
            ]
        case = "Ready"
    elif mat > shop_cal:
        binding = "supply"
        headline = "Planner: supply is slower than the shop for this draft"
        summary = (
            f"{bottleneck_material or 'Material'} needs about {mat} calendar days. "
            f"The shop would be ready in about {shop_cal} calendar days ({shop_work} work days). "
            f"Effective start about {start_calendar_days} calendar days; finish about {finish_calendar_days} including build time."
        )
        bullets = [
            f"Target / auto line: {line}; quantity {quantity}.",
            f"Supply gate: about {mat} cal. days ({bottleneck_material}).",
            f"Shop gate: about {shop_cal} cal. days; extra slack from supply: about {mat - shop_cal} cal. days.",
        ]
        case = "Material Delayed"
    else:
        binding = "shop_floor"
        headline = "Planner: materials look in time — shop floor sets the date"
        summary = (
            f"Materials in this draft look ready within {mat} calendar days; "
            f"the shop clears in {shop_cal} calendar days. "
            f"Start about {start_calendar_days} calendar days; finish about {finish_calendar_days} for quantity {quantity}."
        )
        bullets = [
            f"Line: {line}; materials: {mats}.",
            f"Supply: about {mat} cal. days; shop: about {shop_cal} cal. days.",
            f"Bottleneck line for existing load: {shop_floor_bottleneck_line}.",
        ]
        case = "Material Early"

    decision = f"{headline} {summary}"
    glossary_entries = _build_glossary_entries(
        headline=headline,
        summary=summary,
        bullets=bullets,
        reference_quantity=quantity,
        reference_quantity_basis="planner_form",
    )

    return {
        "version": ADVISOR_VERSION,
        "glossary": GLOSSARY,
        "glossary_entries": glossary_entries,
        "binding": binding,
        "headline": headline,
        "summary": summary,
        "bullets": bullets,
        "case": case,
        "decision": decision,
        "labels": {
            "shop_floor_clear_work_days": shop_work,
            "shop_floor_clear_calendar_days": shop_cal,
            "supply_ready_calendar_days": mat,
            "new_order_start_calendar_days": start_calendar_days,
            "new_order_finish_calendar_days": finish_calendar_days,
            "processing_calendar_days": processing_calendar_days,
            "quantity": quantity,
            "line": line,
        },
    }


def maybe_llm_polish_advisor(advisor: Dict[str, Any]) -> Dict[str, Any]:
    """
    Optional OpenAI pass: clearer headline, summary, bullets. No extra packages.
    Env: OPENAI_API_KEY, optional ADVISOR_LLM_MODEL (default gpt-4o-mini).
    """
    key = (os.environ.get("OPENAI_API_KEY") or "").strip()
    if not key:
        return advisor
    model = (os.environ.get("ADVISOR_LLM_MODEL") or "gpt-4o-mini").strip()

    payload = {
        "model": model,
        "temperature": 0.35,
        "response_format": {"type": "json_object"},
        "messages": [
            {
                "role": "system",
                "content": (
                    "You rewrite manufacturing timeline advisor text for operators. "
                    "Use short, plain English. Never invent numbers — only use facts from the user JSON. "
                    "Return JSON with keys: headline (max 90 chars), summary (2-4 sentences), bullets (array of 3-5 short strings, no markdown bold)."
                ),
            },
            {
                "role": "user",
                "content": json.dumps(
                    {
                        "binding": advisor.get("binding"),
                        "headline": advisor.get("headline"),
                        "summary": advisor.get("summary"),
                        "bullets": advisor.get("bullets"),
                        "labels": advisor.get("labels"),
                    },
                    ensure_ascii=False,
                ),
            },
        ],
    }
    req = urllib.request.Request(
        "https://api.openai.com/v1/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {key}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        txt = raw["choices"][0]["message"]["content"]
        polished = json.loads(txt)
        out = dict(advisor)
        out["llm_model"] = model
        out["headline"] = str(polished.get("headline") or advisor["headline"])[:200]
        out["summary"] = str(polished.get("summary") or advisor["summary"])[:1200]
        bl = polished.get("bullets")
        if isinstance(bl, list) and bl:
            out["bullets"] = [str(b)[:400] for b in bl[:8]]
        out["decision"] = f"{out['headline']} {out['summary']}"
        labels = out.get("labels") or {}
        ref_qty = int(labels.get("reference_quantity") or labels.get("quantity") or 1)
        out["glossary_entries"] = _build_glossary_entries(
            headline=out["headline"],
            summary=out["summary"],
            bullets=out.get("bullets") or [],
            reference_quantity=ref_qty,
            reference_quantity_basis=labels.get("reference_quantity_basis"),
            llm_model=model,
        )
        return out
    except (urllib.error.URLError, urllib.error.HTTPError, KeyError, json.JSONDecodeError, TypeError) as e:
        out = dict(advisor)
        out["llm_error"] = str(e)[:300]
        labels = out.get("labels") or {}
        ref_qty = int(labels.get("reference_quantity") or labels.get("quantity") or 1)
        out["glossary_entries"] = _build_glossary_entries(
            headline=out.get("headline", ""),
            summary=out.get("summary", ""),
            bullets=out.get("bullets") or [],
            reference_quantity=ref_qty,
            reference_quantity_basis=labels.get("reference_quantity_basis"),
            llm_error=out["llm_error"],
        )
        return out
