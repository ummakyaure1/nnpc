#!/usr/bin/env python3
"""
AI research collector (web search with sources).

For each block, Claude searches the web for facts about that licence: status, operator,
partners and shares, fields, export point, production and recent events. Every fact must
come with the page it came from and an exact quote. The collector then checks each quote:
  1. it opens the source page itself and looks for the quote, or
  2. if the page cannot be opened, the quote must match a passage the search engine
     returned for that page (the API's own citation text).
The quote must also name the licence or one of its known field names, so a figure is not
attached to the wrong block. Anything that fails is dropped. What passes goes to the MD's
review queue, graded B (secondary source). Nothing is ever filled in from the AI's memory.

Spend is capped: max searches per block and per run (sources.json -> research).
"""
import csv
import json
import os
import re
import sys
from datetime import date, datetime, timezone
from urllib.parse import urlparse

import pipeline_common as pc
import units
from ingest_disclosures import company_key, period_from_label

log = pc.log
COLLECTOR = "research"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

STATUSES = ["producing", "development", "exploration", "shut_in", "relinquished", "revoked", "under_conversion"]
KINDS = ["status", "operator", "partner", "field", "export_point", "production", "event", "licence_dates", "crude", "terrain", "contract"]

RECORD_TOOL = {
    "name": "record_block_research",
    "description": "Record the facts found about this licence. Call this once, at the end.",
    "input_schema": {
        "type": "object",
        "properties": {
            "facts": {"type": "array", "items": {"type": "object", "properties": {
                "kind": {"type": "string", "enum": KINDS},
                "status": {"type": ["string", "null"], "enum": STATUSES + [None]},
                "company": {"type": ["string", "null"]},
                "interest_pct": {"type": ["number", "null"]},
                "field_name": {"type": ["string", "null"]},
                "facility_name": {"type": ["string", "null"]},
                "facility_type": {"type": ["string", "null"], "enum": ["terminal", "fpso", "pipeline", "flow_station", None]},
                "period_label": {"type": ["string", "null"], "description": "e.g. '2025', 'H1 2026', 'Q3 2026'"},
                "period_start": {"type": ["string", "null"]}, "period_end": {"type": ["string", "null"]},
                "volume_basis": {"type": ["string", "null"], "enum": ["gross", "net", "working_interest", "unknown", None]},
                "oil_value": {"type": ["number", "null"]}, "oil_unit": {"type": ["string", "null"]},
                "gas_value": {"type": ["number", "null"]}, "gas_unit": {"type": ["string", "null"]},
                "event_date": {"type": ["string", "null"]},
                "effective_date": {"type": ["string", "null"], "description": "For a partner change: the date it took effect."},
                "award_date": {"type": ["string", "null"]}, "expiry_date": {"type": ["string", "null"]},
                "terrain": {"type": ["string", "null"], "enum": ["onshore", "swamp", "shallow_offshore", "deep_offshore", "frontier_inland", None]},
                "contract_type": {"type": ["string", "null"], "enum": ["JV", "PSC", "service_contract", "sole_risk", "marginal_field", None]},
                "crude_grade": {"type": ["string", "null"], "description": "Crude blend name, e.g. 'Bonny Light'."},
                "export_stream": {"type": ["string", "null"], "description": "The export stream/terminal blend it is sold as."},
                "detail": {"type": "string", "description": "One plain sentence stating the fact."},
                "source_url": {"type": "string", "description": "The page the quote is from."},
                "source_title": {"type": ["string", "null"]},
                "published_date": {"type": ["string", "null"]},
                "quote": {"type": "string", "description": "Exact sentence copied from that page, naming the licence or field."},
            }, "required": ["kind", "detail", "source_url", "quote"]}},
            "not_found": {"type": "array", "items": {"type": "string", "enum": KINDS},
                          "description": "Kinds searched for but not found in any source."},
        },
        "required": ["facts", "not_found"],
    },
}

SYSTEM = (
    "You research Nigerian oil and gas licences for an executive database. Use ONLY what you find in web "
    "search results. Never state anything from your own memory. Every fact needs the exact page it came from "
    "and a sentence copied word for word from that page; the sentence must name the licence (e.g. 'OML 130') "
    "or one of its fields. Prefer regulators (NUPRC, NMDPRA, NEITI), the companies themselves, and established "
    "trade press. Prefer the most recent source; ignore sources older than about three years for status, "
    "operator and shares. If sources disagree, record each with its own source. If you find nothing for a "
    "kind, list it in not_found rather than guessing. Before calling the record tool, write a short summary of "
    "what you found, citing your sources."
)


# ---------------------------------------------------------------------------
# Which blocks, and what names they go by
# ---------------------------------------------------------------------------
def known_names() -> dict:
    """{title: [field names]} from the field-name file in data/reference/aliases (if present)."""
    names = {}
    path = os.path.join(ROOT, "data", "reference", "aliases")
    if os.path.isdir(path):
        for f in os.listdir(path):
            if f.endswith(".csv"):
                with open(os.path.join(path, f), encoding="utf-8-sig") as fh:
                    for r in csv.DictReader(fh):
                        if str(r.get("ambiguous", "")).lower() == "true":
                            continue
                        t = pc.normalise_title(r.get("title_number"))
                        if t and r.get("alias"):
                            names.setdefault(t, set()).add(r["alias"].strip())
    return {t: sorted(v) for t, v in names.items()}


def blocks_in_scope(cfg: dict) -> list:
    titles = [pc.normalise_title(t) for t in cfg.get("titles", []) if pc.normalise_title(t)]
    if titles:
        return titles
    if cfg.get("scope") == "all":
        path = os.path.join(ROOT, "data", "reference", "boundaries", "concession_map_2022.geojson")
        if os.path.exists(path):
            feats = json.load(open(path, encoding="utf-8")).get("features", [])
            return sorted({pc.normalise_title(f["properties"].get("title")) for f in feats} - {None},
                          key=lambda t: (t.split()[0], int(t.split()[1])))
    return list(pc.TARGET_ASSETS)


# ---------------------------------------------------------------------------
# Claude with web search
# ---------------------------------------------------------------------------
def _searches(resp) -> int:
    stu = getattr(resp.usage, "server_tool_use", None)
    return int(getattr(stu, "web_search_requests", 0) or 0) if stu else 0


def research_block(title: str, fields: list, cfg: dict):
    """Returns (record_tool_input, citations_by_url, searches_used)."""
    max_uses = int(cfg.get("max_searches_per_block", 5))
    search_tool = {"type": cfg.get("web_search_tool", "web_search_20250305"), "name": "web_search", "max_uses": max_uses}
    if cfg.get("blocked_domains"):
        search_tool["blocked_domains"] = cfg["blocked_domains"]
    names = f" Known field names in this licence: {', '.join(fields[:12])}." if fields else ""
    prompt = (f"Research Nigerian oil and gas licence {title}.{names} Find, with sources: its current status "
              f"(producing, development, exploration, shut-in, relinquished, revoked or under conversion), operator, "
              f"partners and their percentage interests, field names, the terminal or FPSO its crude is exported "
              f"through, its terrain (onshore, swamp, shallow offshore, deep offshore or inland frontier basin), its contract type (joint venture, production sharing contract, service contract, sole risk or marginal field), the crude grade or blend it is sold as, the licence award and expiry (or renewal) dates, recent production figures with their period, for any partner change the date it took effect, and notable events in the last two years "
              f"(awards, renewals, divestments, first oil, shutdowns). Today is {date.today().isoformat()}.")
    messages = [{"role": "user", "content": prompt}]
    citations, used, result = {}, 0, None
    for step in range(6):
        force = step == 5 or (step > 0 and messages[-1]["role"] == "user" and "Now call" in str(messages[-1]["content"]))
        resp = pc._client().messages.create(
            model=pc.ANTHROPIC_MODEL, max_tokens=8000, system=SYSTEM,
            tools=[search_tool, RECORD_TOOL],
            tool_choice={"type": "tool", "name": RECORD_TOOL["name"]} if force else {"type": "auto"},
            messages=messages)
        used += _searches(resp)
        pc.STATS["claude_input_tokens"] += resp.usage.input_tokens
        pc.STATS["claude_output_tokens"] += resp.usage.output_tokens
        for block in resp.content:
            for c in getattr(block, "citations", None) or []:
                url, txt = getattr(c, "url", None), getattr(c, "cited_text", None)
                if url and txt:
                    citations.setdefault(url, []).append(txt)
            if block.type == "tool_use" and block.name == RECORD_TOOL["name"]:
                result = block.input
        if result is not None:
            break
        messages.append({"role": "assistant", "content": resp.content})
        if resp.stop_reason == "pause_turn":
            continue  # the server paused a long search turn; let it carry on
        messages.append({"role": "user", "content": "Now call record_block_research with the facts and their sources."})
    return result or {"facts": [], "not_found": []}, citations, used


# ---------------------------------------------------------------------------
# Checking each fact
# ---------------------------------------------------------------------------
_PAGE_CACHE = {}


def page_text(url: str) -> str:
    if url in _PAGE_CACHE:
        return _PAGE_CACHE[url]
    text = ""
    try:
        r = pc.fetch(url, attempts=1, timeout=25)
        ctype = r.headers.get("Content-Type", "").lower()
        if "pdf" in ctype or r.content[:4] == b"%PDF":
            text = pc.pdf_text(r.content, max_pages=300)
        elif "html" in ctype or "text" in ctype:
            text = pc.html_to_text(r.text)
    except Exception:
        text = ""
    _PAGE_CACHE[url] = text
    return text


def _squash(s: str) -> str:
    return re.sub(r"[^a-z0-9%.]", "", pc._norm(s))


def check_fact(f: dict, title: str, fields: list, citations: dict):
    """Returns (ok, method). Relevance first, then the quote against the page or the search citations."""
    quote = f.get("quote") or ""
    q = _squash(quote)
    names = [title] + [n for n in fields if len(n) >= 4]
    if f.get("kind") == "field" and f.get("field_name"):
        names.append(f["field_name"])
    if not any(_squash(n) and _squash(n) in q for n in names):
        return False, "quote does not name the licence or a known field"
    if len(q) < 25:
        return False, "quote too short to check"
    text = page_text(f["source_url"])
    if text and len(text) > 200:
        if pc.evidence_found(text, quote) or q[:120] in _squash(text):
            return True, "found on source page"
    for cited in citations.get(f["source_url"], []):
        c = _squash(cited)
        if len(c) >= 25 and (c in q or q[:len(c)] in c or c[:60] in q):
            return True, "matches search engine citation"
    return False, "quote not found on the page or in the search results"


# ---------------------------------------------------------------------------
# Turning facts into review-queue records
# ---------------------------------------------------------------------------
def to_items(title: str, facts: list, run_month: str) -> dict:
    out = {"assets": [], "asset_partners": [], "asset_alias": [], "evacuation_route": [], "asset_production": [],
           "asset_fact": []}
    stamp = datetime.now(timezone.utc).isoformat()
    for f in facts:
        src = {"source_url": f["source_url"], "source_name": urlparse(f["source_url"]).netloc.removeprefix("www."),
               "source_title": f.get("source_title"), "published_at": f.get("published_date")}
        base = {"title_number": title, "is_target_asset": title in pc.TARGET_ASSETS, "evidence": f["quote"],
                "evidence_verified": True, "verification": f["_method"], "detail": f.get("detail"),
                "suggested_grade": "B", "research_model": pc.ANTHROPIC_MODEL, "researched_at": stamp, **src}
        k, item = f["kind"], None
        key_parts = (title, k, f["source_url"])
        if k == "status" and f.get("status") in STATUSES:
            item = ("assets", {**base, "fields": {"status": f["status"]}, "as_of": f.get("published_date"),
                               "null_means": "not stated; keep current value"}, (f["status"],))
        elif k in ("operator", "partner") and f.get("company"):
            pct = f.get("interest_pct")
            if pct is not None and not 0 <= float(pct) <= 100:
                continue
            item = ("asset_partners", {**base, "company": f["company"].strip(), "interest_pct": pct,
                                       "is_operator": k == "operator", "as_of": f.get("published_date"),
                                       "effective_from": pc.normalise_date(f["effective_date"]) if f.get("effective_date") else None},
                    (company_key(f["company"]), pct, k))
        elif k == "field" and f.get("field_name"):
            item = ("asset_alias", {**base, "alias": f["field_name"].strip(), "alias_type": "field", "ambiguous": False,
                                    "source": {"publisher": src["source_name"], "title": f.get("source_title"),
                                               "url": f["source_url"], "licensed": False}},
                    (f["field_name"].strip().lower(),))
        elif k == "export_point" and f.get("facility_name"):
            ftype = f.get("facility_type") or "terminal"
            item = ("evacuation_route", {**base, "mode": "fpso" if ftype == "fpso" else ("pipeline" if ftype == "pipeline" else "terminal"),
                                         "segments": [{"seq": 1, "facility_name": f["facility_name"].strip(), "facility_type": ftype}],
                                         "basis": f.get("detail")}, (f["facility_name"].strip().lower(),))
        elif k == "production":
            start, end, note = period_from_label(f.get("period_label"), f.get("period_start"), f.get("period_end"))
            if not start or not end:
                continue
            days = units.period_days(start=start, end=end)
            oil, on = units.to_daily(f.get("oil_value"), f.get("oil_unit"), units.OIL_UNITS, days)
            gas, gn = units.to_daily(f.get("gas_value"), f.get("gas_unit"), units.GAS_UNITS, days)
            if oil is None and gas is None:
                continue
            item = ("asset_production", {**base, "company": f.get("company"), "period_label": f.get("period_label"),
                                         "period_start": start, "period_end": end, "basis": "secondary_reported",
                                         "volume_basis": f.get("volume_basis") or "unknown", "oil_bpd": oil, "gas_mmscf_d": gas,
                                         "values_as_printed": {x: f.get(x) for x in ("oil_value", "oil_unit", "gas_value", "gas_unit") if f.get(x) is not None},
                                         "conversion_notes": "; ".join(n for n in (on, gn, note) if n) or None},
                    (start, end, oil, gas))
        elif k == "licence_dates" and (f.get("award_date") or f.get("expiry_date")):
            dates = {x: pc.normalise_date(f[x]) for x in ("award_date", "expiry_date") if f.get(x)}
            dates = {x: v for x, v in dates.items() if re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(v))}
            if dates:
                item = ("assets", {**base, "fields": dates, "as_of": f.get("published_date"),
                                   "null_means": "not stated; keep current value"}, tuple(sorted(dates.items())))
        elif k in ("terrain", "contract") and f.get("terrain" if k == "terrain" else "contract_type"):
            key = "terrain" if k == "terrain" else "contract_type"
            item = ("assets", {**base, "fields": {key: f[key]}, "as_of": f.get("published_date"),
                               "null_means": "not stated; keep current value"}, (key, f[key]))
        elif k == "crude" and (f.get("crude_grade") or f.get("export_stream")):
            crude = {x: f[x].strip() for x in ("crude_grade", "export_stream") if f.get(x)}
            item = ("assets", {**base, "fields": crude, "as_of": f.get("published_date"),
                               "null_means": "not stated; keep current value"}, tuple(sorted(crude.items())))
        elif k == "event":
            item = ("asset_fact", {**base, "fact_type": "other", "published_at": f.get("event_date") or f.get("published_date")},
                    (pc._norm(f["quote"])[:120],))
        if item:
            target, data, extra = item
            out[target].append({"proposed_data": data, "source_url": f["source_url"],
                                "dedupe_key": pc.make_key("research", *key_parts, *extra)})
    # Flag stated shares adding up to more than 100% for this block
    shares = [i["proposed_data"] for i in out["asset_partners"] if i["proposed_data"].get("interest_pct") is not None]
    by_company = {}
    for s in shares:
        by_company.setdefault(company_key(s["company"]), s)
    total = sum(float(s["interest_pct"]) for s in by_company.values())
    if total > 100.5:
        for s in shares:
            s["shares_conflict"] = f"shares found for {title} add up to {total:g}% across sources; check before approving"
    return out


def main() -> int:
    if not pc.check_env():
        return 1
    cfg = pc.load_config().get("research") or {}
    all_blocks = blocks_in_scope(cfg)
    per_run = int(cfg.get("max_blocks_per_run", 11))
    if cfg.get("rotate") and len(all_blocks) > per_run:
        # Each week takes the next batch, so every block gets researched in turn and then the cycle repeats.
        week = date.today().toordinal() // 7
        start = (week * per_run) % len(all_blocks)
        blocks = (all_blocks[start:] + all_blocks[:start])[:per_run]
        log.info(f"Rotating through {len(all_blocks)} blocks: this run starts at #{start + 1}")
    else:
        blocks = all_blocks[:per_run]
    fields = known_names()
    cap = int(cfg.get("max_searches_per_run", 60))
    log.info(f"Researching {len(blocks)} block(s); search cap {cap} per run "
             f"({cfg.get('max_searches_per_block', 5)} per block)")
    for t in blocks:
        log.info(f"  {t}: known fields {fields.get(t, [])[:8]}")
    if pc.DRY_RUN:
        log.info("DRY_RUN: no searches made.")
        return 0

    run_month = date.today().strftime("%Y-%m")
    totals, used, kept, dropped = {}, 0, 0, 0
    for title in blocks:
        if used + int(cfg.get("max_searches_per_block", 5)) > cap:
            log.warning(f"Search cap reached ({used}/{cap}); remaining blocks wait for the next run.")
            break
        try:
            result, citations, n = research_block(title, fields.get(title, []), cfg)
        except Exception as e:
            log.warning(f"{title}: research failed: {e}")
            continue
        used += n
        good = []
        for f in result.get("facts") or []:
            if not f.get("source_url", "").startswith("http"):
                dropped += 1
                continue
            ok, method = check_fact(f, title, fields.get(title, []), citations)
            if ok:
                f["_method"] = method
                good.append(f)
            else:
                dropped += 1
                log.info(f"  {title}: dropped {f.get('kind')} ({method}): {str(f.get('detail'))[:90]}")
        kept += len(good)
        log.info(f"{title}: {n} search(es), {len(result.get('facts') or [])} fact(s) found, {len(good)} passed checks; "
                 f"not found: {result.get('not_found') or '-'}")
        for target, items in to_items(title, good, run_month).items():
            if items:
                totals.setdefault(target, []).extend(items)

    for target, items in totals.items():
        try:
            pc.post_staging(target, list({i["dedupe_key"]: i for i in items}.values()), COLLECTOR)
        except Exception as e:
            log.error(f"Could not send {len(items)} '{target}' record(s): {e}")
    pc.write_summary(f"### AI research (web search with sources)\n- Blocks researched: {len(blocks)}\n"
                     f"- Searches used: {used} of {cap} (about ${used * 0.01:.2f} in search fees, plus AI usage)\n"
                     f"- Facts passed checks: {kept}; dropped: {dropped}\n" +
                     "\n".join(f"- {t}: {len(v)} proposed" for t, v in totals.items()))
    log.info(f"Research done: {kept} fact(s) kept, {dropped} dropped, {used} search(es).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
