"""XBRL/XML and NSE financial-results-data parser for quarterly financials.

Extracts non-dimensional quarter/instant facts from company XBRL instance
documents (and NSE structured ``corporates-financial-results-data`` JSON
for pre-2018 or non-XBRL filings), normalizes monetary values to INR Crores,
and returns a canonical dict matching the ``quarterly_financials`` schema.
"""

from __future__ import annotations

import re
import uuid
import xml.etree.ElementTree as ET
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

_XBRLI_NS = "{http://www.xbrl.org/2003/instance}"

# Context tags whose period facts are reported YTD (FourD) on H1/Annual filings
_CASHFLOW_PREFIXES = (
    "cash_flows_",
    "adjustments_for_",
    "net_increase_decrease_in_cash",
)

# Direct XBRL snake_case -> ClickHouse column aliases (Ind-AS, Banking, Non-Ind-AS, Insurance)
_XBRL_COLUMN_ALIASES: dict[str, str] = {
    "assets": "total_assets",
    "liabilities": "total_liabilities",
    "debt_equity_ratio": "debt_to_equity_ratio",
    "interest_service_coverage_ratio": "interest_coverage_ratio",
    "cash_and_cash_equivalents_cash_flow_statement": "cash_and_cash_equivalents_at_end_of_period",
    "cash_flows_from_used_in_operating_activities": "cash_flows_from_operating_activities",
    "cash_flows_from_used_in_investing_activities": "cash_flows_from_investing_activities",
    "cash_flows_from_used_in_financing_activities": "cash_flows_from_financing_activities",
    "increase_decrease_in_cash_and_cash_equivalents": "net_increase_decrease_in_cash",
    "other_comprehensive_income_net_of_taxes": "other_comprehensive_income_net_of_tax",
    "profit_loss_for_the_period": "profit_loss_for_period",
    "profit_loss_from_ordinary_activities_after_tax": "profit_loss_for_period_from_continuing_operations",
    "profit_loss_for_the_period_from_continuing_operations": "profit_loss_for_period_from_continuing_operations",
    "profit_loss_from_ordinary_activities_before_tax": "profit_before_tax",
    "profit_before_exceptional_and_extraordinary_items_and_tax": "profit_before_exceptional_items_and_tax",
    "interest_expended": "finance_costs",
    "basic_earnings_per_share_before_extraordinary_items": "basic_earnings_loss_per_share_from_continuing_operations",
    "basic_earnings_per_share_after_extraordinary_items": "basic_earnings_loss_per_share_from_continuing_and_discontinued_operations",
    "diluted_earnings_per_share_before_extraordinary_items": "diluted_earnings_loss_per_share_from_continuing_operations",
    "diluted_earnings_per_share_after_extraordinary_items": "diluted_earnings_loss_per_share_from_continuing_and_discontinued_operations",
}

# Numeric non-monetary tags that must never be scaled to INR Crores
_NON_SCALED_TAGS = {
    "scrip_code",
    "face_value_of_equity_share_capital",
    "book_value_per_share",
    "number_of_shares_outstanding",
    "weighted_average_number_of_shares_outstanding_basic",
    "weighted_average_number_of_shares_outstanding_diluted",
    "debt_equity_ratio",
    "debt_to_equity_ratio",
    "debt_service_coverage_ratio",
    "interest_service_coverage_ratio",
    "interest_coverage_ratio",
    "current_ratio",
    "quick_ratio",
    "asset_turnover",
    "asset_to_equity_ratio",
    "return_on_equity",
    "return_on_assets",
    "operating_margin",
    "net_margin",
}

# String columns preserved verbatim rather than coerced to float
_STRING_FACT_TAGS = {
    "symbol": "symbol",
    "name_of_the_company": "company_name",
    "scrip_code": "scrip_code",
    "nature_of_report_standalone_consolidated": "statement_type",
    "whether_results_are_audited_or_unaudited": "audited_status",
    "reporting_quarter": "period_description",
    "level_of_rounding_used_in_financial_statements": "level_of_rounding",
}


def _local_name(tag: str) -> str:
    if "}" in tag:
        return tag.split("}", 1)[1]
    return tag


def _camel_to_snake(name: str) -> str:
    """Convert CamelCase to snake_case."""
    s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", name)
    s2 = re.sub("([a-z0-9])([A-Z])", r"\1_\2", s1)
    return s2.lower()


def _to_float(text: str | None) -> float | None:
    if text is None:
        return None
    s = str(text).strip()
    if s == "" or s == "-" or s.lower() in ("nan", "null", "none"):
        return None
    try:
        return float(s.replace(",", ""))
    except Exception:
        return None


def _parse_iso_date(text: str | None) -> date | None:
    if not text:
        return None
    s = str(text).strip()
    if not s or s == "-":
        return None
    try:
        return datetime.fromisoformat(s[:10]).date()
    except Exception:
        for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y/%m/%d", "%d/%m/%Y"):
            try:
                return datetime.strptime(s, fmt).date()
            except Exception:
                continue
    return None


def _normalize_statement_type(val: Any) -> str:
    s = str(val or "").strip().lower()
    if "consolidat" in s and "non" not in s:
        return "CONSOLIDATED"
    if "standalone" in s or "non-consolidat" in s or "non consolidat" in s:
        return "STANDALONE"
    return "STANDALONE"


def _normalize_audited(val: Any) -> str | None:
    s = str(val or "").strip().lower()
    if not s or s in ("none", "nan", "-"):
        return None
    if "un-audit" in s or "unaudit" in s:
        return "Un-Audited"
    if "audit" in s:
        return "Audited"
    return str(val).strip()


def _compute_derived_metrics(record: dict[str, Any]) -> None:
    """Populate derived fallback fields and financial ratios in place."""
    if record.get("revenue_from_operations") is None:
        for rev_fallback in ("interest_earned", "net_premium_income", "income"):
            if record.get(rev_fallback) is not None:
                record["revenue_from_operations"] = record[rev_fallback]
                break

    if record.get("profit_loss_for_period") is None:
        for fallback_key in (
            "profit_loss_for_period_from_continuing_operations",
            "profit_or_loss_attributable_to_owners_of_parent",
        ):
            if record.get(fallback_key) is not None:
                record["profit_loss_for_period"] = record[fallback_key]
                break

    rev = record.get("revenue_from_operations") or record.get("income")
    profit = record.get("profit_loss_for_period")
    pbt = record.get("profit_before_tax")
    fin = record.get("finance_costs") or 0.0
    equity = record.get("equity")
    assets = record.get("total_assets")
    curr_a = record.get("current_assets")
    curr_l = record.get("current_liabilities")

    if rev and rev > 0:
        if record.get("net_margin") is None and profit is not None:
            record["net_margin"] = round((profit / rev) * 100.0, 4)
        if record.get("operating_margin") is None and pbt is not None:
            record["operating_margin"] = round(((pbt + fin) / rev) * 100.0, 4)
    if assets and assets > 0:
        if record.get("return_on_assets") is None and profit is not None:
            record["return_on_assets"] = round((profit / assets) * 100.0, 4)
        if record.get("asset_turnover") is None and rev is not None:
            record["asset_turnover"] = round(rev / assets, 4)
    if equity and equity > 0:
        if record.get("return_on_equity") is None and profit is not None:
            record["return_on_equity"] = round((profit / equity) * 100.0, 4)
        if record.get("asset_to_equity_ratio") is None and assets is not None:
            record["asset_to_equity_ratio"] = round(assets / equity, 4)
    if curr_a is not None and curr_l and curr_l > 0:
        if record.get("current_ratio") is None:
            record["current_ratio"] = round(curr_a / curr_l, 4)
        if record.get("quick_ratio") is None and record.get("inventories") is not None:
            record["quick_ratio"] = round((curr_a - record["inventories"]) / curr_l, 4)


def _extract_contexts_and_units(
    root: ET.Element,
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    contexts: dict[str, dict[str, Any]] = {}
    for ctx in root.findall(f".//{_XBRLI_NS}context"):
        cid = ctx.get("id")
        if not cid:
            continue
        ident = ctx.findtext(f"{_XBRLI_NS}entity/{_XBRLI_NS}identifier")
        period = ctx.find(f"{_XBRLI_NS}period")
        pstart = (
            _parse_iso_date(period.findtext(f"{_XBRLI_NS}startDate"))
            if period is not None
            else None
        )
        pend = (
            _parse_iso_date(period.findtext(f"{_XBRLI_NS}endDate")) if period is not None else None
        )
        instant = (
            _parse_iso_date(period.findtext(f"{_XBRLI_NS}instant")) if period is not None else None
        )
        has_dims = any(el.tag.endswith(("explicitMember", "typedMember")) for el in ctx.iter())
        contexts[cid] = {
            "entity_identifier": ident.strip() if ident else None,
            "period_start": pstart,
            "period_end": pend,
            "instant": instant,
            "has_dimensions": has_dims,
        }

    units: dict[str, str] = {}
    for unit in root.findall(f".//{_XBRLI_NS}unit"):
        uid = unit.get("id")
        if not uid:
            continue
        measure = unit.findtext(f"{_XBRLI_NS}measure")
        if measure:
            units[uid] = measure.strip().lower()
        elif unit.find(f"{_XBRLI_NS}divide") is not None:
            num = (
                unit.findtext(f"{_XBRLI_NS}divide/{_XBRLI_NS}unitNumerator/{_XBRLI_NS}measure")
                or ""
            )
            den = (
                unit.findtext(f"{_XBRLI_NS}divide/{_XBRLI_NS}unitDenominator/{_XBRLI_NS}measure")
                or ""
            )
            units[uid] = f"{num.strip().lower()}/{den.strip().lower()}"
        else:
            units[uid] = uid.lower()
    return contexts, units


def _select_primary_contexts(
    root: ET.Element, contexts: dict[str, dict[str, Any]]
) -> tuple[date | None, str | None, str | None, str | None]:
    """Identify target period_end, primary quarter context, YTD context, and instant context."""
    reported_end: date | None = None
    for elem in root.iter():
        if _local_name(elem.tag) == "DateOfEndOfReportingPeriod" and elem.text:
            cid = elem.attrib.get("contextRef")
            if cid is None or not contexts.get(cid, {}).get("has_dimensions", False):
                candidate = _parse_iso_date(elem.text)
                if candidate and (reported_end is None or candidate > reported_end):
                    reported_end = candidate

    if reported_end is None:
        all_ends = [
            info["period_end"] or info["instant"]
            for info in contexts.values()
            if not info["has_dimensions"] and (info["period_end"] or info["instant"])
        ]
        reported_end = max(all_ends) if all_ends else None

    dur_candidates = [
        (cid, info)
        for cid, info in contexts.items()
        if not info["has_dimensions"]
        and info["period_start"] is not None
        and info["period_end"] is not None
        and (reported_end is None or info["period_end"] == reported_end)
    ]
    # Prefer exact OneD if matching reported_end, else shortest duration (quarter over YTD)
    dur_candidates.sort(
        key=lambda item: (
            0 if item[0] == "OneD" else 1,
            (item[1]["period_end"] - item[1]["period_start"]).days,
        )
    )
    primary_dur = dur_candidates[0][0] if dur_candidates else None

    ytd_candidates = sorted(
        dur_candidates,
        key=lambda item: (
            -(item[1]["period_end"] - item[1]["period_start"]).days,
            0 if item[0] == "FourD" else 1,
        ),
    )
    ytd_dur = ytd_candidates[0][0] if ytd_candidates else None
    if ytd_dur == primary_dur:
        ytd_dur = None

    inst_candidates = [
        (cid, info)
        for cid, info in contexts.items()
        if not info["has_dimensions"]
        and info["instant"] is not None
        and (reported_end is None or info["instant"] == reported_end)
    ]
    inst_candidates.sort(key=lambda item: (0 if item[0] == "OneI" else 1, item[0]))
    primary_inst = inst_candidates[0][0] if inst_candidates else None
    # Fallback for 2018-2019 NSE XMLs that omit <xbrli:context id="OneD"/"OneI"/"FourD">
    # declarations while referencing them directly in facts.
    referenced_cids = {
        el.attrib.get("contextRef") for el in root.iter() if el.attrib.get("contextRef")
    }
    if "OneD" not in contexts and "OneD" in referenced_cids:
        contexts["OneD"] = {
            "entity_identifier": None,
            "period_start": None,
            "period_end": reported_end,
            "instant": None,
            "has_dimensions": False,
        }
        primary_dur = "OneD"
    if "FourD" not in contexts and "FourD" in referenced_cids:
        contexts["FourD"] = {
            "entity_identifier": None,
            "period_start": None,
            "period_end": reported_end,
            "instant": None,
            "has_dimensions": False,
        }
        if ytd_dur is None:
            ytd_dur = "FourD"
    if "OneI" not in contexts and "OneI" in referenced_cids:
        contexts["OneI"] = {
            "entity_identifier": None,
            "period_start": None,
            "period_end": None,
            "instant": reported_end,
            "has_dimensions": False,
        }
        primary_inst = "OneI"

    return reported_end, primary_dur, ytd_dur, primary_inst


def parse_xbrl_bytes(content: bytes, source: str = "NSE") -> dict[str, Any]:
    """Parse XBRL/XML bytes into a normalized dict (INR Crores)."""
    root = ET.fromstring(content)
    contexts, units = _extract_contexts_and_units(root)
    period_end, primary_dur, ytd_dur, primary_inst = _select_primary_contexts(root, contexts)

    now = datetime.now(UTC)
    record: dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "event_time": now,
        "ingest_time": now,
        "source": source,
        "schema_version": "xbrl-v2",
        "period_end_date": period_end,
    }
    metadata: dict[str, str] = {}
    ytd_cashflows: dict[str, float] = {}
    fallback_strings: dict[str, str] = {}

    for elem in root.iter():
        tag_local = _local_name(elem.tag)
        if tag_local in ("xbrl", "context", "unit", "schemaRef", "entity", "identifier", "period"):
            continue
        cid = elem.attrib.get("contextRef")
        if not cid or cid not in contexts:
            continue
        ctx_info = contexts[cid]
        if ctx_info["has_dimensions"]:
            continue

        value_text = elem.text.strip() if elem.text else ""
        if not value_text or value_text == "-":
            continue

        if not record.get("entity_id") and ctx_info.get("entity_identifier"):
            record["entity_id"] = ctx_info["entity_identifier"]

        col_raw = _camel_to_snake(tag_local)
        col_name = _XBRL_COLUMN_ALIASES.get(col_raw, col_raw)
        unit_ref = elem.attrib.get("unitRef")

        # String / metadata facts (no unitRef)
        if unit_ref is None:
            target_key = _STRING_FACT_TAGS.get(col_name)
            if cid == primary_dur or cid == primary_inst:
                if target_key == "statement_type":
                    record["statement_type"] = _normalize_statement_type(value_text)
                elif target_key == "audited_status":
                    record["audited_status"] = _normalize_audited(value_text)
                elif target_key in ("scrip_code", "level_of_rounding"):
                    metadata[target_key] = value_text
                elif target_key:
                    record.setdefault(target_key, value_text)
                elif col_name == "date_of_board_meeting_when_financial_results_were_approved":
                    dt_val = _parse_iso_date(value_text)
                    if dt_val:
                        record.setdefault("filing_date", dt_val)
            elif target_key:
                fallback_strings.setdefault(target_key, value_text)
            continue

        # Numeric facts with unitRef
        raw_val = _to_float(value_text)
        if raw_val is None:
            continue

        unit_text = units.get(unit_ref, str(unit_ref)).lower()
        is_monetary_inr = (
            ("iso4217:inr" in unit_text or unit_text == "inr")
            and "/" not in unit_text
            and "share" not in unit_text
            and "pure" not in unit_text
        )

        if is_monetary_inr and col_name not in _NON_SCALED_TAGS:
            scaled_val = raw_val / 1e7  # Standardize all INR values to Crores
        else:
            scaled_val = raw_val

        # Duration vs Instant context assignment
        if cid in (primary_dur, primary_inst):
            if col_name == "interest_earned":
                metadata["interest_earned"] = str(round(scaled_val, 4))
            record.setdefault(col_name, scaled_val)
        elif cid == ytd_dur and col_name.startswith(_CASHFLOW_PREFIXES):
            ytd_cashflows.setdefault(col_name, scaled_val)

    for key, val in ytd_cashflows.items():
        record.setdefault(key, val)

    for target_key, val in fallback_strings.items():
        if target_key == "statement_type" and "statement_type" not in record:
            record["statement_type"] = _normalize_statement_type(val)
        elif target_key == "audited_status" and "audited_status" not in record:
            record["audited_status"] = _normalize_audited(val)
        elif target_key in ("scrip_code", "level_of_rounding"):
            metadata.setdefault(target_key, val)
        else:
            record.setdefault(target_key, val)

    # Ensure symbol is populated cleanly
    if not record.get("symbol") and record.get("entity_id"):
        ent = str(record["entity_id"])
        record["symbol"] = ent.rsplit("/", 1)[-1] if "/" in ent else ent
    if record.get("symbol"):
        record["symbol"] = str(record["symbol"]).strip().upper()
        record["entity_id"] = record["symbol"]

    if "net_premium_income" in record:
        metadata.setdefault(
            "net_premium_income", str(round(float(record["net_premium_income"]), 4))
        )
    if "interest_earned" in metadata:
        record.setdefault("revenue_from_operations", float(metadata["interest_earned"]))

    _compute_derived_metrics(record)
    record.setdefault("statement_type", "STANDALONE")
    if primary_dur and primary_dur in contexts:
        ps = contexts[primary_dur].get("period_start")
        pe = contexts[primary_dur].get("period_end")
        if ps and pe:
            days = (pe - ps).days
            record.setdefault(
                "period_type",
                "ANNUAL" if days > 300 else ("HALF_YEARLY" if days > 150 else "QUARTERLY"),
            )
    record.setdefault("period_type", "QUARTERLY")
    record["metadata"] = {str(k): str(v) for k, v in metadata.items() if v is not None}
    return record


def parse_xbrl_file(path: Path) -> dict[str, Any]:
    """Parse an XBRL/XML file on disk and return a normalized dict."""
    return parse_xbrl_bytes(Path(path).read_bytes(), source="NSE")


def parse_nse_results_data(
    payload: dict[str, Any],
    master_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Parse NSE ``/api/corporates-financial-results-data`` JSON into canonical INR Crores."""
    master_meta = master_meta or {}
    rd = payload.get("resultsData2") or payload.get("resultsData") or {}
    if not isinstance(rd, dict):
        rd = {}

    def _lakh_to_cr(*keys: str) -> float | None:
        for k in keys:
            v = _to_float(rd.get(k))
            if v is not None:
                return v / 100.0
        return None

    def _num(*keys: str) -> float | None:
        fallback_zero: float | None = None
        for k in keys:
            v = _to_float(rd.get(k))
            if v is not None:
                if v != 0.0:
                    return v
                fallback_zero = 0.0
        return fallback_zero

    now = datetime.now(UTC)
    period_end = master_meta.get("period_end_date") or _parse_iso_date(payload.get("periodEndDT"))
    stmt_type = _normalize_statement_type(
        master_meta.get("statement_type") or payload.get("conNonCon")
    )
    sym = str(master_meta.get("symbol") or "").strip().upper()

    record: dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "event_time": now,
        "ingest_time": now,
        "source": "NSE_RESULTS_API",
        "schema_version": "results-api-v1",
        "entity_id": sym or None,
        "symbol": sym or None,
        "company_name": master_meta.get("company_name") or payload.get("longname"),
        "cin": master_meta.get("cin"),
        "period_end_date": period_end,
        "period_type": master_meta.get("period_type") or "QUARTERLY",
        "statement_type": stmt_type,
        "filing_date": master_meta.get("filing_date")
        or _parse_iso_date(str(payload.get("filingDate") or "").split(" ")[0]),
        "audited_status": master_meta.get("audited_status")
        or _normalize_audited(payload.get("resType")),
        "cumulative_status": master_meta.get("cumulative_status")
        or payload.get("cumlativeNonCumlative"),
        "accounting_standard": master_meta.get("accounting_standard"),
        "period_description": master_meta.get("period_description") or payload.get("perType"),
        "revenue_from_operations": _lakh_to_cr("re_net_sale", "re_gro_inc", "re_int_earned"),
        "other_income": _lakh_to_cr("re_oth_inc_new", "re_oth_inc", "re_oth_opr_inc"),
        "income": _lakh_to_cr("re_total_inc", "re_tot_inc"),
        "expenses": _lakh_to_cr("re_oth_tot_exp", "re_tot_exp_exc_pro_cont"),
        "employee_benefit_expense": _lakh_to_cr("re_staff_cost", "re_prov_emp_pay"),
        "depreciation_depletion_and_amortisation_expense": _lakh_to_cr("re_depr_und_exp"),
        "finance_costs": _lakh_to_cr("re_int_new", "re_int_expd", "re_int"),
        "other_expenses": _lakh_to_cr("re_oth_exp", "re_oth_oper_exp"),
        "profit_before_exceptional_items_and_tax": _lakh_to_cr(
            "re_pro_aft_int_bef_excep", "re_pro_loss_bef_tax"
        ),
        "profit_before_tax": _lakh_to_cr("re_pro_loss_bef_tax", "re_pro_aft_int_bef_excep"),
        "current_tax": _lakh_to_cr("re_curr_tax"),
        "deferred_tax": _lakh_to_cr("re_deff_tax"),
        "tax_expense": _lakh_to_cr("re_tax"),
        "profit_loss_for_period_from_continuing_operations": _lakh_to_cr(
            "re_proloss_ord_act", "re_net_profit", "re_con_pro_loss"
        ),
        "profit_loss_for_period": _lakh_to_cr(
            "re_net_profit", "re_proloss_ord_act", "re_con_pro_loss"
        ),
        "basic_earnings_loss_per_share_from_continuing_and_discontinued_operations": _num(
            "re_basic_eps_for_cont_dic_opr", "re_bsc_eps_bfr_exi", "re_basic_eps"
        ),
        "basic_earnings_loss_per_share_from_continuing_operations": _num(
            "re_basic_eps_for_cont_dic_opr", "re_bsc_eps_bfr_exi", "re_basic_eps"
        ),
        "diluted_earnings_loss_per_share_from_continuing_and_discontinued_operations": _num(
            "re_dilut_eps_for_cont_dic_opr", "re_dil_eps_bfr_exi", "re_diluted_eps"
        ),
        "diluted_earnings_loss_per_share_from_continuing_operations": _num(
            "re_dilut_eps_for_cont_dic_opr", "re_dil_eps_bfr_exi", "re_diluted_eps"
        ),
        "face_value_of_equity_share_capital": _num("re_face_val"),
        "paid_up_value_of_equity_share_capital": _lakh_to_cr("re_pdup"),
        "debt_to_equity_ratio": _num("re_debt_eqt_rat"),
        "debt_service_coverage_ratio": _num("re_debt_ser_cov"),
        "interest_coverage_ratio": _num("re_int_ser_cov"),
        "return_on_assets": _num("re_ret_asset"),
    }

    if record["income"] is None and record["revenue_from_operations"] is not None:
        record["income"] = record["revenue_from_operations"] + (record["other_income"] or 0.0)

    metadata: dict[str, str] = {}
    int_earned = _lakh_to_cr("re_int_earned")
    if int_earned is not None:
        metadata["interest_earned"] = str(round(int_earned, 4))
    if payload.get("seqnum") is not None:
        metadata["seq_num"] = str(payload["seqnum"])
    if payload.get("attachment_filename"):
        metadata["attachment_filename"] = str(payload["attachment_filename"])

    _compute_derived_metrics(record)
    record["metadata"] = metadata
    return record
