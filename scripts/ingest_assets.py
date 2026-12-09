#!/usr/bin/env python3
"""
Licence register collector (the OMLs).

Reads NUPRC acreage / licensing reports and proposes register details for each title:
  - 'assets'          status, type, operator, contract type, area, terrain, dates
  - 'asset_partners'  each partner and its equity share, where the report lists them
Scope is the 11 pilot titles by default ("scope": "all" in sources.json widens it).
"""
import hashlib
import re
import sys
from urllib.parse import unquote, urlparse

import pipeline_common as pc

log = pc.log
COLLECTOR = "assets"

STATUS_MAP = {"produc": "producing", "develop": "development", "explor": "exploration", "shut": "shut_in",
              "relinqu": "relinquished", "revok": "revoked", "conver": "under_conversion"}
# Plain "offshore" is deliberately not mapped: it does not say shallow or deep, and must not overwrite the
# map-derived depth class. It travels as terrain_as_printed instead.
TERRAIN_MAP = {"deep": "deep_offshore", "shallow": "shallow_offshore", "continental shelf": "shallow_offshore",
               "swamp": "swamp", "land": "onshore", "onshore": "onshore", "inland": "frontier_inland",
               "frontier": "frontier_inland", "anambra": "frontier_inland", "benue": "frontier_inland",
               "chad": "frontier_inland", "sokoto": "frontier_inland", "bida": "frontier_inland"}
# Register fields the portal accepts on approval (anything else is sent under "as_printed").
REGISTER_FIELDS = {"title_type", "contract_type", "status", "area_km2", "terrain", "basin", "state", "lga",
                   "award_date", "expiry_date", "water_depth_min_m", "water_depth_max_m", "crude_grade", "export_stream"}

CONTRACT_MAP = {"production sharing": "PSC", "joint venture": "JV", "service": "service_contract",
                "sole": "sole_risk", "marginal": "marginal_field", "indigenous": "sole_risk"}
# Abbreviations NUPRC prints in its concession report, matched as whole words only.
CONTRACT_ABBREV = {"psc": "PSC", "jv": "JV", "jva": "JV", "sr": "sole_risk", "sc": "service_contract",
                   "rsc": "service_contract", "mf": "marginal_field", "mfa": "marginal_field"}


def map_contract(value):
    tokens = set(re.findall(r"[a-z]+", (value or "").lower()))
    for abbrev, out in CONTRACT_ABBREV.items():
        if abbrev in tokens:
            return out
    return _map(value, CONTRACT_MAP)

TITLES_TOOL = {
    "name": "record_titles",
    "description": "Record register details for each licence row in the report.",
    "input_schema": {
        "type": "object",
        "properties": {
            "report_title": {"type": "string"},
            "as_of": {"type": ["string", "null"], "description": "Date or period the report describes, as printed."},
            "rows": {"type": "array", "items": {"type": "object", "properties": {
                "title_number": {"type": "string", "description": "As printed, e.g. 'OML 18'."},
                "title_type": {"type": ["string", "null"]},
                "operator": {"type": ["string", "null"]},
                "partners": {"type": "array", "items": {"type": "object", "properties": {
                    "company": {"type": "string"}, "interest_pct": {"type": ["number", "null"]}},
                    "required": ["company", "interest_pct"]}},
                "contract_type": {"type": ["string", "null"], "description": "As printed (JV, PSC, ...)."},
                "status": {"type": ["string", "null"], "description": "As printed."},
                "area_km2": {"type": ["number", "null"], "description": "Only if printed in km2."},
                "terrain": {"type": ["string", "null"], "description": "As printed (onshore, swamp, deep offshore...)."},
                "basin": {"type": ["string", "null"]},
                "field_names": {"type": "array", "items": {"type": "string"},
                                "description": "Field name(s) printed for this row, e.g. 'Olua'. Empty if none."},
                "parent_title": {"type": ["string", "null"],
                                 "description": "Parent licence printed for this row (e.g. 'OML 25'), or null."},
                "state": {"type": ["string", "null"]},
                "award_date": {"type": ["string", "null"], "description": "YYYY-MM-DD if printed."},
                "expiry_date": {"type": ["string", "null"], "description": "YYYY-MM-DD if printed."},
                "page": {"type": ["integer", "null"]},
                "evidence": {"type": "string", "description": "Text copied exactly from the row."},
            }, "required": ["title_number", "partners", "evidence"]}},
        },
        "required": ["report_title", "rows"],
    },
}


def _map(value, table):
    v = (value or "").lower()
    return next((out for key, out in table.items() if key in v), None)


def guess_period(url: str) -> str:
    name = unquote(urlparse(url).path.rsplit("/", 1)[-1]).lower()
    years = re.findall(r"(?<!\d)((?:19|20)\d{2})(?!\d)", name)
    return max(years) if years else "0000"


def discover(cfg: dict) -> list:
    index = cfg["reports_index"]
    prefix = urlparse(index).path.rstrip("/")
    on_site = pc.same_site([index])
    kws = [k.lower() for k in cfg["report_keywords"]]

    def wanted(url, v):
        return pc.file_ext(url) == "pdf" and any(k in unquote(f"{url} {v['found_on']}").lower() for k in kws)

    links = pc.crawl_with_fallback([index], lambda u: on_site(u) and urlparse(u).path.startswith(prefix),
                                   wanted, max_pages=40, depth=2)
    series = {}
    for url, v in links.items():
        if wanted(url, v):
            slug = urlparse(v["found_on"]).path.rstrip("/").rsplit("/", 1)[-1] or "reports"
            series.setdefault(slug, []).append(url)
    selected = []
    for slug, urls in sorted(series.items()):
        urls.sort(key=guess_period, reverse=True)
        log.info(f"Series '{slug}': {len(urls)} report(s)")
        for i, u in enumerate(urls[:10], 1):
            log.info(f"  {i:>2}. {u}{'  <- selected' if i <= int(cfg.get('max_reports_per_series', 1)) else ''}")
        selected += urls[: int(cfg.get("max_reports_per_series", 1))]
    return selected


def process_report(url: str, scope: str) -> tuple:
    pdf = pc.fetch_pdf(url)
    text = pc.pdf_text(pdf)
    sha = hashlib.sha256(pdf).hexdigest()
    if pc.already_seen(source_sha256=sha):
        log.info(f"  already received this exact report (sha256 {sha[:12]}...); skipping.")
        return [], [], []
    focus = ("Only record rows for these titles: " + ", ".join(pc.TARGET_ASSETS)) if scope == "pilots" \
        else "Record every licence row."
    out = {"report_title": None, "as_of": None, "rows": []}
    for first_page, part in pc.pdf_chunks(pdf, 15):
        res = pc.call_tool(
            "You transcribe licence registers exactly as printed. Never add facts from your own knowledge; "
            "use null when a value is not printed.",
            [pc.pdf_document_block(part), {"type": "text", "text": f"{focus}\nCopy each row's text as evidence. "
                                           "Page numbers are relative to this document."}],
            TITLES_TOOL)
        out["report_title"] = out["report_title"] or res.get("report_title")
        out["as_of"] = out["as_of"] or res.get("as_of")
        for row in res.get("rows") or []:
            if isinstance(row.get("page"), int):
                row["page"] += first_page - 1
            out["rows"].append(row)
    log.info(f"  report: {out.get('report_title')} | as of {out.get('as_of')} | {len(out['rows'])} row(s)")

    assets, partners, aliases = [], [], []
    for row in out.get("rows") or []:
        title = pc.normalise_title(row.get("title_number"))
        if not title or (scope == "pilots" and title not in pc.TARGET_ASSETS):
            continue
        verified = pc.row_verified(text, row.get("evidence", ""), names=[title],
                                   numbers=[row["area_km2"]] if isinstance(row.get("area_km2"), (int, float)) else [])
        if verified is False:
            log.warning(f"  dropped {title}: its evidence text was not found in the PDF")
            continue
        fields = {
            "title_type": title.split()[0],
            "title_type_as_printed": row.get("title_type"),
            "operator": row.get("operator"),
            "contract_type": map_contract(row.get("contract_type")),
            "contract_type_as_printed": row.get("contract_type"),
            "status": _map(row.get("status"), STATUS_MAP),
            "status_as_printed": row.get("status"),
            "area_km2": row.get("area_km2"),
            "terrain": _map(row.get("terrain"), TERRAIN_MAP),
            "terrain_as_printed": row.get("terrain"),
            "basin": row.get("basin"), "state": row.get("state"),
            "parent_title_as_printed": row.get("parent_title"),
            "field_names_as_printed": ", ".join(row.get("field_names") or []) or None,
            "award_date": row.get("award_date"), "expiry_date": row.get("expiry_date"),
        }
        fields = {k: v for k, v in fields.items() if v not in (None, "", [])}
        # Only send fields the portal's register accepts; everything else travels as context.
        as_printed = {k: fields.pop(k) for k in list(fields) if k not in REGISTER_FIELDS}
        common = {"title_number": title, "is_target_asset": title in pc.TARGET_ASSETS,
                  "report_title": out.get("report_title"), "as_of": out.get("as_of"),
                  "source_page": row.get("page"), "evidence": row.get("evidence"),
                  "evidence_verified": verified, "suggested_grade": "A",
                  "source_name": "NUPRC", "source_url": url}
        if not fields and not row.get("operator"):
            continue
        assets.append({"proposed_data": {**common, "fields": fields, "as_printed": as_printed,
                                         "null_means": "not stated; keep current value"},
                       "source_url": url, "dedupe_key": pc.make_key("asset2", sha, title, sorted(fields.items()))})
        for fname in row.get("field_names") or []:
            fname = re.sub(r"\s+", " ", str(fname)).strip(" -.,")
            if len(re.sub(r"[^A-Za-z]", "", fname)) < 3:
                continue
            aliases.append({"proposed_data": {"title_number": title, "is_target_asset": title in pc.TARGET_ASSETS,
                                              "alias": fname, "alias_type": "field", "ambiguous": False,
                                              "as_of": out.get("as_of"), "evidence": row.get("evidence"),
                                              "source": {"publisher": "NUPRC", "title": out.get("report_title"),
                                                         "url": url, "licensed": False},
                                              "suggested_grade": "A"},
                            "source_url": url, "dedupe_key": pc.make_key("alias", title, fname.lower())})
        listed = [p for p in (row.get("partners") or []) if p.get("company")]
        op = (row.get("operator") or "").strip()
        if op and not any(p["company"].strip().lower() == op.lower() for p in listed):
            listed.append({"company": op, "interest_pct": None})
        for p in listed:
            partners.append({"proposed_data": {**common, "company": p["company"].strip(),
                                               "interest_pct": p.get("interest_pct"),
                                               "is_operator": bool(row.get("operator")) and
                                               p["company"].strip().lower() == str(row.get("operator")).strip().lower()},
                             "source_url": url,
                             "dedupe_key": pc.make_key("partner2", sha, title, p["company"].strip().lower(),
                                                       p.get("interest_pct"))})
    return assets, partners, aliases


def main() -> int:
    if not pc.check_env():
        return 1
    cfg = pc.load_config()["assets"]
    reports = discover(cfg)
    if not reports:
        log.error("No licence or acreage reports found. Run with dry_run and check the crawl log.")
        return 1
    if pc.DRY_RUN:
        log.info("DRY_RUN: discovery only.")
        return 0
    all_assets, all_partners, all_aliases, failures = [], [], [], 0
    for url in reports:
        try:
            a, p, al = process_report(url, cfg.get("scope", "pilots"))
            all_aliases += al
            all_assets += a
            all_partners += p
        except Exception as e:
            failures += 1
            log.warning(f"Failed on {url}: {e}")
    pc.post_staging("assets", all_assets, COLLECTOR)
    pc.post_staging("asset_partners", all_partners, COLLECTOR)
    try:
        pc.post_staging("asset_alias", list({a["dedupe_key"]: a for a in all_aliases}.values()), COLLECTOR)
    except Exception as e:  # field names are a bonus; never fail the register run because of them
        log.warning(f"Could not send {len(all_aliases)} field name(s): {e}")
    found = sorted({a["proposed_data"]["title_number"] for a in all_assets})
    missing = [t for t in pc.TARGET_ASSETS if t not in found]
    pc.write_summary(f"### Licence register\n- Reports read: {len(reports) - failures}/{len(reports)}\n"
                     f"- Title proposals: {len(all_assets)}; partner proposals: {len(all_partners)}; field names: {len(all_aliases)}\n"
                     f"- Pilot titles not found in these reports: {', '.join(missing) or 'none'}")
    log.info(f"Pilot titles found: {found or 'none'}; not found: {missing or 'none'}")
    return 1 if failures == len(reports) else 0


if __name__ == "__main__":
    sys.exit(main())
