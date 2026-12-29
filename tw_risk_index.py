#!/usr/bin/env python3
"""
Taiwan Strait Early-Warning Risk Index (公開 API 輕量完整版)
零第三方依賴（純 Python 3.10+ 標準庫），即時並行抓取 5 大類、14 個免 Key 公開端點並計算 0-100 風險分數：
  1. 外交撤僑／旅遊警示   (25 分): 美 (10) + 日 (7) + 英 (4) + 加 (4) 四國共振
  2. 海空戰爭險與空域禁令 (25 分): 美國 FAA (9) + 歐盟 EASA CZIB (8) + 英國 LMA JWC PDF (8)
  3. 實體運作與基礎設施   (20 分): 桃園機場外籍航空取消率 (8) + IODA 台灣斷網警報 (7) + GPSJam 干擾率 (5)
  4. 預測市場隱含機率     (18 分): Polymarket 公開 Gamma API (台海軍事衝突／封鎖／入侵)
  5. 資金外逃雙重價差     (12 分): MAX + BitoPro 雙交易所 USDT/TWD 溢價 (7) + TSM ADR 折溢價 (5)
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import io
import json
import re
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
import zlib
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

URLS = {
    "us_state_rss": "https://travel.state.gov/_res/rss/TAsTWs.xml",
    "jp_mofa_xml": "https://www.ezairyu.mofa.go.jp/opendata/country/0886L.xml",
    "uk_fcdo_api": "https://www.gov.uk/api/content/foreign-travel-advice/taiwan",
    "ca_travel_json": "https://data.international.gc.ca/travel-voyage/index-alpha-eng.json",
    "faa_restrictions": "https://www.faa.gov/air_traffic/publications/us_restrictions/",
    "easa_czib": "https://www.easa.europa.eu/en/domains/air-operations/czibs",
    "lma_jwc_page": "https://lmalloyds.com/specialist-areas/underwriting/listed-areas/",
    "tpe_flights_txt": "https://www.taoyuan-airport.com/uploads/flightx/a_flight_v4.txt",
    "ioda_alerts": "https://api.ioda.inetintel.cc.gatech.edu/v2/outages/alerts",
    "gpsjam_manifest": "https://gpsjam.org/data/manifest.csv",
    "gpsjam_day_tpl": "https://gpsjam.org/data/{date}-h3_4.csv",
    "polymarket": "https://gamma-api.polymarket.com/public-search?q=china%20taiwan",
    "max_usdt_twd": "https://max-api.maicoin.com/api/v2/tickers/usdttwd",
    "bitopro_usdt_twd": "https://api.bitopro.com/v3/tickers/usdt_twd",
    "yf_tsm": "https://query1.finance.yahoo.com/v8/finance/chart/TSM?range=10d&interval=1d",
    "yf_2330": "https://query1.finance.yahoo.com/v8/finance/chart/2330.TW?range=10d&interval=1d",
    "yf_twd": "https://query1.finance.yahoo.com/v8/finance/chart/TWD=X?range=10d&interval=1d",
}

MANUAL_CHECKS = [
    ("國防部即時軍事動態", "https://www.mnd.gov.tw/"),
    ("ISW China-Taiwan Updates", "https://www.understandingwar.org/"),
]

TAIWAN_AIRSPACE_RE = re.compile(r"\b(?:taiwan|taipei|rctp)\b", re.IGNORECASE)
TAIWAN_MARITIME_RE = re.compile(r"\b(?:taiwan|taiwan\s+strait|formosa)\b", re.IGNORECASE)
MILITARY_MARKET_RE = re.compile(
    r"\b(?:invade|invasion|blockade|blockades|military|clash|war|attack|quarantine)\b",
    re.IGNORECASE,
)

# 台灣籍客運航空 IATA 代碼（排除後用來衡量外籍航空退場率）
TW_CARRIERS = {"CI", "BR", "JX", "IT", "AE", "B7"}

# 台灣本島與台灣海峽精準 H3 Resolution 4 六角格（21.6°N–25.8°N, 119.0°E–122.4°E，共 101 格，排除中國福建內陸）
TAIWAN_STRAIT_H3_RES4 = frozenset({
    "8441a45ffffffff", "8441a49ffffffff", "8441a4dffffffff", "8441a61ffffffff",
    "8441a65ffffffff", "8441a67ffffffff", "8441a69ffffffff", "8441a6bffffffff",
    "8441a6dffffffff", "8441b59ffffffff", "8441b5bffffffff", "844b125ffffffff",
    "844b801ffffffff", "844b805ffffffff", "844b807ffffffff", "844b809ffffffff",
    "844b80dffffffff", "844b829ffffffff", "844b841ffffffff", "844b843ffffffff",
    "844b845ffffffff", "844b847ffffffff", "844b849ffffffff", "844b84bffffffff",
    "844b84dffffffff", "844b855ffffffff", "844b859ffffffff", "844b85dffffffff",
    "844b861ffffffff", "844b863ffffffff", "844b865ffffffff", "844b867ffffffff",
    "844b869ffffffff", "844b86bffffffff", "844b86dffffffff", "844ba01ffffffff",
    "844ba03ffffffff", "844ba05ffffffff", "844ba07ffffffff", "844ba09ffffffff",
    "844ba0bffffffff", "844ba0dffffffff", "844ba11ffffffff", "844ba15ffffffff",
    "844ba17ffffffff", "844ba19ffffffff", "844ba1dffffffff", "844ba21ffffffff",
    "844ba23ffffffff", "844ba25ffffffff", "844ba27ffffffff", "844ba29ffffffff",
    "844ba2bffffffff", "844ba2dffffffff", "844ba31ffffffff", "844ba33ffffffff",
    "844ba35ffffffff", "844ba37ffffffff", "844ba39ffffffff", "844ba3bffffffff",
    "844ba3dffffffff", "844ba41ffffffff", "844ba43ffffffff", "844ba45ffffffff",
    "844ba47ffffffff", "844ba49ffffffff", "844ba4bffffffff", "844ba4dffffffff",
    "844ba51ffffffff", "844ba53ffffffff", "844ba55ffffffff", "844ba57ffffffff",
    "844ba5dffffffff", "844ba61ffffffff", "844ba63ffffffff", "844ba65ffffffff",
    "844ba67ffffffff", "844ba69ffffffff", "844ba6bffffffff", "844ba6dffffffff",
    "844bb01ffffffff", "844bb03ffffffff", "844bb05ffffffff", "844bb07ffffffff",
    "844bb09ffffffff", "844bb0bffffffff", "844bb11ffffffff", "844bb13ffffffff",
    "844bb15ffffffff", "844bb17ffffffff", "844bb19ffffffff", "844bb1bffffffff",
    "844bb1dffffffff", "844bb2bffffffff", "844bb31ffffffff", "844bb33ffffffff",
    "844bb39ffffffff", "844bb3bffffffff", "844bb3dffffffff", "844bb51ffffffff",
    "844bb53ffffffff", "844bb55ffffffff", "844bb57ffffffff", "844bb59ffffffff",
    "844bb5bffffffff", "844bb5dffffffff",
})


@dataclass
class SourceResult:
    name: str
    ok: bool
    score: float
    max_score: float
    summary: str
    details: dict[str, Any] = field(default_factory=dict)
    error: str | None = None


def http_get_bytes(url: str, timeout: int = 12) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def http_get(url: str, timeout: int = 12) -> str:
    return http_get_bytes(url, timeout=timeout).decode("utf-8", errors="replace")


def clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def linear_scale(val: float, x0: float, x1: float, y0: float, y1: float) -> float:
    if val <= x0:
        return y0
    if val >= x1:
        return y1
    return y0 + (val - x0) / (x1 - x0) * (y1 - y0)


# ---------------------------------------------------------------------------
# 1. 外交撤僑／旅遊警示 (滿分 25: 美 10 + 日 7 + 英 4 + 加 4)
# ---------------------------------------------------------------------------
def score_us_advisory(title: str, description: str) -> tuple[float, dict[str, Any]]:
    level_match = re.search(r"Level\s+(\d)", title, re.IGNORECASE)
    level = int(level_match.group(1)) if level_match else 0
    desc_lower = description.lower()
    has_ad = "authorized departure" in desc_lower
    has_od = "ordered departure" in desc_lower

    base_map = {1: 0.0, 2: 3.0, 3: 7.0, 4: 10.0}
    score = base_map.get(level, 0.0)
    if has_ad:
        score = min(10.0, score + 2.0)
    if has_od:
        score = 10.0
    return score, {"level": level, "authorized_departure": has_ad, "ordered_departure": has_od}


def fetch_us_advisory() -> SourceResult:
    try:
        xml_text = http_get(URLS["us_state_rss"])
        root = ET.fromstring(xml_text)
        for item in root.findall(".//item"):
            title = (item.findtext("title") or "").strip()
            if "taiwan" in title.lower():
                desc = item.findtext("description") or ""
                pub_date = (item.findtext("pubDate") or "").strip()
                score, info = score_us_advisory(title, desc)
                info["title"] = title
                info["pub_date"] = pub_date
                return SourceResult(
                    name="美國國務院旅遊警示",
                    ok=True,
                    score=score,
                    max_score=10.0,
                    summary=f"{title} (更新: {pub_date})",
                    details=info,
                )
        return SourceResult("美國國務院旅遊警示", False, 0.0, 10.0, "RSS 中找不到 Taiwan 項目", error="Taiwan item not found")
    except Exception as e:
        return SourceResult("美國國務院旅遊警示", False, 0.0, 10.0, f"抓取失敗: {e}", error=str(e))


def score_jp_mofa(levels: dict[int, int]) -> tuple[float, int]:
    highest = 0
    for lvl in (4, 3, 2, 1):
        if levels.get(lvl, 0) > 0:
            highest = lvl
            break
    score_map = {0: 0.0, 1: 1.5, 2: 3.5, 3: 5.5, 4: 7.0}
    return score_map[highest], highest


def fetch_jp_mofa() -> SourceResult:
    try:
        xml_text = http_get(URLS["jp_mofa_xml"])
        root = ET.fromstring(xml_text)
        levels = {
            lvl: int((root.findtext(f"riskLevel{lvl}") or "0").strip())
            for lvl in (1, 2, 3, 4)
        }
        last_mod = root.attrib.get("lastModified", "")
        score, highest = score_jp_mofa(levels)
        label = f"危險等級 Level {highest}" if highest > 0 else "Level 0 (無危險警示)"
        return SourceResult(
            name="日本外務省危險情報",
            ok=True,
            score=score,
            max_score=7.0,
            summary=f"{label} (更新: {last_mod})",
            details={"highest_level": highest, "levels": levels, "last_modified": last_mod},
        )
    except Exception as e:
        return SourceResult("日本外務省危險情報", False, 0.0, 7.0, f"抓取失敗: {e}", error=str(e))


def score_uk_fcdo(alert_status: list[str]) -> float:
    joined = " ".join(alert_status).lower()
    if not alert_status:
        return 0.0
    if "avoid_all_travel_to_whole_country" in joined or "avoid_all_but_essential_travel_to_whole_country" in joined:
        return 4.0
    return 2.0


def fetch_uk_fcdo() -> SourceResult:
    try:
        data = json.loads(http_get(URLS["uk_fcdo_api"]))
        alerts = data.get("details", {}).get("alert_status") or []
        updated = data.get("public_updated_at", "")
        score = score_uk_fcdo(alerts)
        summary = f"無旅遊警示 (更新: {updated[:10]})" if not alerts else f"警示: {', '.join(alerts)} ({updated[:10]})"
        return SourceResult(
            name="英國外交部旅遊警示",
            ok=True,
            score=score,
            max_score=4.0,
            summary=summary,
            details={"alert_status": alerts, "updated": updated},
        )
    except Exception as e:
        return SourceResult("英國外交部旅遊警示", False, 0.0, 4.0, f"抓取失敗: {e}", error=str(e))


def score_ca_travel(advisory_state: int) -> float:
    # Canada JSON 0-indexed: 0=Normal, 1=High caution, 2=Avoid non-essential, 3=Avoid all travel
    return {0: 0.0, 1: 1.0, 2: 2.5, 3: 4.0}.get(advisory_state, 0.0)


def fetch_ca_travel() -> SourceResult:
    try:
        data = json.loads(http_get(URLS["ca_travel_json"]))
        tw = data.get("data", {}).get("TW")
        if not tw:
            return SourceResult("加拿大旅遊警示", False, 0.0, 4.0, "JSON 中找不到 TW 資料", error="TW not found")
        state = int(tw.get("advisory-state", 0))
        text = tw.get("eng", {}).get("advisory-text", "")
        updated = tw.get("date-published", {}).get("date", "")
        score = score_ca_travel(state)
        return SourceResult(
            name="加拿大旅遊警示",
            ok=True,
            score=score,
            max_score=4.0,
            summary=f"State {state}: {text} (更新: {updated[:10]})",
            details={"advisory_state": state, "advisory_text": text, "updated": updated},
        )
    except Exception as e:
        return SourceResult("加拿大旅遊警示", False, 0.0, 4.0, f"抓取失敗: {e}", error=str(e))


# ---------------------------------------------------------------------------
# 2. 海空戰爭險與空域禁令 (滿分 25: FAA 9 + EASA 8 + LMA JWC 8)
# ---------------------------------------------------------------------------
def extract_main_html(html: str) -> str:
    m = re.search(r"<main\b[^>]*>(.*?)</main>", html, re.IGNORECASE | re.DOTALL)
    return m.group(1) if m else html


def extract_pdf_text(pdf_bytes: bytes) -> str:
    """純標準庫解析未加密 FlateDecode PDF 中的 BT...ET 文字區塊。"""
    texts: list[str] = []
    for stream in re.findall(rb"stream\r?\n(.*?)\r?\nendstream", pdf_bytes, re.S):
        try:
            dec = zlib.decompress(stream).decode("latin1", errors="ignore")
        except Exception:
            continue
        for bt in re.findall(r"BT(.*?)ET", dec, re.S):
            parts = re.findall(r"\(([^()]*)\)", bt)
            chunk = "".join(parts).strip()
            if chunk:
                texts.append(chunk)
    return "\n".join(texts)


def fetch_faa_restrictions() -> SourceResult:
    try:
        html = http_get(URLS["faa_restrictions"])
        if "KICZ" not in html and "NOTAM" not in html:
            return SourceResult("美國 FAA 禁航公告", False, 0.0, 9.0, "頁面結構異常，未檢出 NOTAM/KICZ 基準字樣", error="Invalid page marker")
        main_html = extract_main_html(html)
        text = re.sub(r"<[^>]+>", " ", main_html)
        hits = sorted(set(m.group(0) for m in TAIWAN_AIRSPACE_RE.finditer(text)))
        score = 9.0 if hits else 0.0
        summary = f"命中台灣空域關鍵字: {', '.join(hits)}" if hits else "無台灣／台北飛航情報區 (RCTP) 禁航或安全警告"
        return SourceResult("美國 FAA 禁航公告", True, score, 9.0, summary, details={"hits": hits})
    except Exception as e:
        return SourceResult("美國 FAA 禁航公告", False, 0.0, 9.0, f"抓取失敗: {e}", error=str(e))


def fetch_easa_czib() -> SourceResult:
    try:
        html = http_get(URLS["easa_czib"])
        if "CZIB-" not in html:
            return SourceResult("歐盟 EASA 衝突區公報", False, 0.0, 8.0, "頁面結構異常，未檢出 CZIB 編號", error="Invalid page marker")
        main_html = extract_main_html(html)
        text = re.sub(r"<[^>]+>", " ", main_html)
        hits = sorted(set(m.group(0) for m in TAIWAN_AIRSPACE_RE.finditer(text)))
        score = 8.0 if hits else 0.0
        summary = f"命中台灣空域關鍵字: {', '.join(hits)}" if hits else "無針對台灣／RCTP 之現役衝突區公報 (CZIB)"
        return SourceResult("歐盟 EASA 衝突區公報", True, score, 8.0, summary, details={"hits": hits})
    except Exception as e:
        return SourceResult("歐盟 EASA 衝突區公報", False, 0.0, 8.0, f"抓取失敗: {e}", error=str(e))


def parse_jwc_pdf_text(pdf_text: str) -> tuple[bool, float, dict[str, Any]]:
    if "listed areas" not in pdf_text.lower() or "jwla-" not in pdf_text.lower():
        return False, 0.0, {"error": "PDF text missing JWLA / Listed Areas marker"}
    ref_m = re.search(r"(JWLA-\d+)", pdf_text, re.IGNORECASE)
    date_m = re.search(r"JWLA-\d+\s+(\d{1,2}(?:st|nd|rd|th)?\s+[A-Za-z]+\s+\d{4})", pdf_text, re.IGNORECASE)
    hits = sorted(set(m.group(0) for m in TAIWAN_MARITIME_RE.finditer(pdf_text)))
    score = 8.0 if hits else 0.0
    return True, score, {
        "circular_ref": ref_m.group(1).upper() if ref_m else "UNKNOWN",
        "circular_date": date_m.group(1) if date_m else "",
        "hits": hits,
    }


def fetch_lma_jwc() -> SourceResult:
    try:
        html = http_get(URLS["lma_jwc_page"])
        pdfs = re.findall(r'href=["\'](https?://[^"\']*JWLA-\d+[^"\']*\.pdf)["\']', html, re.IGNORECASE)
        if not pdfs:
            return SourceResult("英國 LMA JWC 海運列管水域", False, 0.0, 8.0, "頁面未找到 JWLA PDF 連結", error="No JWLA PDF link")

        def jwla_num(u: str) -> int:
            m = re.search(r"JWLA-(\d+)", u, re.IGNORECASE)
            return int(m.group(1)) if m else 0

        latest_pdf = max(set(pdfs), key=jwla_num)
        pdf_text = extract_pdf_text(http_get_bytes(latest_pdf))
        ok, score, info = parse_jwc_pdf_text(pdf_text)
        info["pdf_url"] = latest_pdf
        if not ok:
            return SourceResult("英國 LMA JWC 海運列管水域", False, 0.0, 8.0, "JWLA PDF 文字解析異常（可能變更編碼）", details=info, error=info.get("error"))
        ref = info["circular_ref"]
        cdate = f" ({info['circular_date']})" if info["circular_date"] else ""
        summary = (
            f"最新 {ref}{cdate} 命中台灣海域關鍵字: {', '.join(info['hits'])}"
            if info["hits"]
            else f"最新 {ref}{cdate} 未將台灣／台灣海峽列入列管水域"
        )
        return SourceResult("英國 LMA JWC 海運列管水域", True, score, 8.0, summary, details=info)
    except Exception as e:
        return SourceResult("英國 LMA JWC 海運列管水域", False, 0.0, 8.0, f"抓取失敗: {e}", error=str(e))


# ---------------------------------------------------------------------------
# 3. 實體運作與基礎設施 (滿分 20: 桃機外籍航空 8 + IODA 斷網 7 + GPSJam 5)
# ---------------------------------------------------------------------------
def score_tpe_cancel_rate(cancel_rate_pct: float) -> float:
    """外籍航空取消率 (%) 對應 0 ~ 8 分。"""
    if cancel_rate_pct <= 5.0:
        return 0.0
    if cancel_rate_pct <= 15.0:
        return round(linear_scale(cancel_rate_pct, 5.0, 15.0, 0.0, 3.0), 2)
    return round(linear_scale(cancel_rate_pct, 15.0, 40.0, 3.0, 8.0), 2)


def fetch_tpe_foreign_cancellations(now_utc: datetime | None = None) -> SourceResult:
    now_tw = (now_utc or datetime.now(timezone.utc)).astimezone(timezone(timedelta(hours=8)))
    today_str = now_tw.strftime("%Y/%m/%d")
    yest_str = (now_tw - timedelta(days=1)).strftime("%Y/%m/%d")
    try:
        raw = http_get_bytes(URLS["tpe_flights_txt"]).decode("cp950", errors="replace")
        rows = [r for r in csv.reader(io.StringIO(raw)) if len(r) > 13]
        if len(rows) < 50:
            return SourceResult("桃園機場外籍航空取消率", False, 0.0, 8.0, f"航班資料筆數異常過少 ({len(rows)})", error="Too few rows")

        day_rows = [r for r in rows if r[6].strip() == today_str]
        scope_label = today_str
        if len(day_rows) < 100:
            # 剛過午夜樣本數偏少時，合併昨天與今天
            day_rows = [r for r in rows if r[6].strip() in (today_str, yest_str)]
            scope_label = f"{yest_str}~{today_str}"

        foreign = [r for r in day_rows if r[2].strip().upper() not in TW_CARRIERS]
        if not foreign:
            return SourceResult("桃園機場外籍航空取消率", False, 0.0, 8.0, "找不到當日外籍客運航班資料", error="No foreign flights")

        cancelled = [r for r in foreign if "取消" in r[13] or "CANCEL" in r[13].upper()]
        rate_pct = (len(cancelled) / len(foreign)) * 100.0
        score = score_tpe_cancel_rate(rate_pct)
        caveat = " (若遇颱風請人工排除天候)" if score > 0 else ""
        summary = f"{scope_label} 外籍航班取消 {len(cancelled)}/{len(foreign)} ({rate_pct:.1f}%){caveat}"
        return SourceResult(
            name="桃園機場外籍航空取消率",
            ok=True,
            score=score,
            max_score=8.0,
            summary=summary,
            details={
                "scope": scope_label,
                "total_day_flights": len(day_rows),
                "foreign_flights": len(foreign),
                "foreign_cancelled": len(cancelled),
                "cancel_rate_pct": round(rate_pct, 2),
            },
        )
    except Exception as e:
        return SourceResult("桃園機場外籍航空取消率", False, 0.0, 8.0, f"抓取失敗: {e}", error=str(e))


def score_ioda_alerts(alerts: list[dict[str, Any]]) -> tuple[float, dict[str, Any]]:
    """依每個 datasource 最新一筆狀態計算現役警報（排除已恢復 normal 者）。滿分 7 分。"""
    latest_by_ds: dict[str, dict[str, Any]] = {}
    for a in alerts:
        ds = str(a.get("datasource") or "unknown")
        t = int(a.get("time") or 0)
        if ds not in latest_by_ds or t >= int(latest_by_ds[ds].get("time") or 0):
            latest_by_ds[ds] = a

    active_crit = [ds for ds, a in latest_by_ds.items() if str(a.get("level", "")).lower() == "critical"]
    active_warn = [ds for ds, a in latest_by_ds.items() if str(a.get("level", "")).lower() == "warning"]

    if len(active_crit) >= 2:
        score = 7.0
    elif len(active_crit) == 1 or len(active_warn) >= 2:
        score = 4.0
    elif len(active_warn) == 1:
        score = 2.0
    else:
        score = 0.0

    return score, {
        "total_24h_records": len(alerts),
        "active_critical": active_crit,
        "active_warning": active_warn,
    }


def fetch_ioda_tw() -> SourceResult:
    try:
        now_ts = int(time.time())
        url = f"{URLS['ioda_alerts']}?entityType=country&entityCode=TW&from={now_ts - 86400}&until={now_ts}"
        data = json.loads(http_get(url))
        alerts = data.get("data")
        if not isinstance(alerts, list):
            return SourceResult("IODA 台灣斷網／海纜警報", False, 0.0, 7.0, "IODA 回傳格式異常", error="Invalid data list")
        score, info = score_ioda_alerts(alerts)
        if info["active_critical"] or info["active_warning"]:
            summary = f"現役異常來源 critical={info['active_critical']} warning={info['active_warning']}"
        else:
            summary = f"近 24 小時無現役全國級斷網警報 (歷史紀錄 {info['total_24h_records']} 筆)"
        return SourceResult("IODA 台灣斷網／海纜警報", True, score, 7.0, summary, details=info)
    except Exception as e:
        return SourceResult("IODA 台灣斷網／海纜警報", False, 0.0, 7.0, f"抓取失敗: {e}", error=str(e))


def score_gpsjam_ratio(high_jam_cell_pct: float) -> float:
    """高干擾 (>10% 低精度) 格子佔比 (%) 對應 0 ~ 5 分。"""
    if high_jam_cell_pct <= 3.0:
        return 0.0
    if high_jam_cell_pct <= 15.0:
        return round(linear_scale(high_jam_cell_pct, 3.0, 15.0, 0.0, 2.5), 2)
    return round(linear_scale(high_jam_cell_pct, 15.0, 35.0, 2.5, 5.0), 2)


def fetch_gpsjam_tw() -> SourceResult:
    try:
        manifest = http_get(URLS["gpsjam_manifest"])
        dates = [ln.split(",")[0].strip() for ln in manifest.splitlines() if re.match(r"^\d{4}-\d{2}-\d{2},", ln)]
        if not dates:
            return SourceResult("GPSJam 台海 GNSS 干擾率", False, 0.0, 5.0, "無法從 manifest 取得最新日期", error="No manifest dates")
        latest_date = dates[-1]
        csv_text = http_get(URLS["gpsjam_day_tpl"].format(date=latest_date), timeout=15)

        observed = 0
        high_jam = 0
        med_jam = 0
        total_good = 0
        total_bad = 0
        for line in csv_text.splitlines()[1:]:
            parts = line.split(",")
            if len(parts) < 3 or parts[0] not in TAIWAN_STRAIT_H3_RES4:
                continue
            good, bad = int(parts[1]), int(parts[2])
            tot = good + bad
            if tot <= 0:
                continue
            observed += 1
            total_good += good
            total_bad += bad
            # GPSJam 官方去雜訊公式: (bad - 1) / (good + bad)
            adj_ratio = max(0, bad - 1) / tot
            if adj_ratio > 0.10:
                high_jam += 1
            elif adj_ratio > 0.02:
                med_jam += 1

        if observed < 20:
            return SourceResult("GPSJam 台海 GNSS 干擾率", False, 0.0, 5.0, f"台海有效觀測格數異常過少 ({observed})", error="Too few observed cells")

        high_pct = (high_jam / observed) * 100.0
        score = score_gpsjam_ratio(high_pct)
        summary = f"{latest_date} 觀測 {observed} 格：高干擾 {high_jam} 格 ({high_pct:.1f}%) / 中干擾 {med_jam} 格 (異常訊號 {total_bad}/{total_good+total_bad})"
        return SourceResult(
            name="GPSJam 台海 GNSS 干擾率",
            ok=True,
            score=score,
            max_score=5.0,
            summary=summary,
            details={
                "date": latest_date,
                "observed_cells": observed,
                "high_jam_cells": high_jam,
                "med_jam_cells": med_jam,
                "high_jam_pct": round(high_pct, 2),
                "total_good": total_good,
                "total_bad": total_bad,
            },
        )
    except Exception as e:
        return SourceResult("GPSJam 台海 GNSS 干擾率", False, 0.0, 5.0, f"抓取失敗: {e}", error=str(e))


# ---------------------------------------------------------------------------
# 4. 預測市場隱含機率 (滿分 18)
# ---------------------------------------------------------------------------
def score_polymarket_prob(p_eff: float) -> float:
    """p_eff 為 0.0 ~ 1.0 之間的有效衝突機率，線性分段映射到 0 ~ 18 分。"""
    if p_eff <= 0.10:
        return round(linear_scale(p_eff, 0.0, 0.10, 0.0, 3.6), 2)
    if p_eff <= 0.25:
        return round(linear_scale(p_eff, 0.10, 0.25, 3.6, 8.5), 2)
    if p_eff <= 0.50:
        return round(linear_scale(p_eff, 0.25, 0.50, 8.5, 14.5), 2)
    return round(linear_scale(p_eff, 0.50, 0.80, 14.5, 18.0), 2)


def fetch_polymarket(now: datetime | None = None) -> SourceResult:
    now = now or datetime.now(timezone.utc)
    try:
        data = json.loads(http_get(URLS["polymarket"]))
        matched: list[dict[str, Any]] = []
        for ev in data.get("events", []):
            if ev.get("closed"):
                continue
            for mkt in ev.get("markets", []):
                if mkt.get("closed"):
                    continue
                q = mkt.get("question") or ""
                if "taiwan" not in q.lower() or not MILITARY_MARKET_RE.search(q):
                    continue
                vol = float(mkt.get("volumeNum") or 0)
                if vol < 10_000:
                    continue
                end_str = mkt.get("endDate") or ""
                try:
                    end_dt = datetime.fromisoformat(end_str.replace("Z", "+00:00"))
                    days_left = (end_dt - now).total_seconds() / 86400.0
                except Exception:
                    days_left = 365.0
                if days_left <= 14:
                    continue
                raw_prices = mkt.get("outcomePrices")
                prices = json.loads(raw_prices) if isinstance(raw_prices, str) else (raw_prices or [])
                if not prices:
                    continue
                matched.append({
                    "question": q,
                    "yes_prob": float(prices[0]),
                    "volume_usd": round(vol),
                    "days_left": round(days_left),
                })

        if not matched:
            return SourceResult("Polymarket 台海衝突機率", False, 0.0, 18.0, "未找到符合條件（剩餘>14天、量>$10k）之軍事合約", error="No active military markets")

        matched.sort(key=lambda x: x["yes_prob"], reverse=True)
        short_term = [m["yes_prob"] for m in matched if m["days_left"] <= 200]
        p_short = max(short_term) if short_term else 0.0
        p_max = matched[0]["yes_prob"]
        p_eff = max(p_short, p_max * 0.7)
        score = score_polymarket_prob(p_eff)
        summary = f"有效風險機率 {p_eff*100:.1f}% (半年內最高 {p_short*100:.1f}% / 全期最高 {p_max*100:.1f}%)"
        return SourceResult(
            name="Polymarket 台海衝突機率",
            ok=True,
            score=score,
            max_score=18.0,
            summary=summary,
            details={"p_eff": round(p_eff, 4), "p_short": p_short, "p_max": p_max, "markets": matched},
        )
    except Exception as e:
        return SourceResult("Polymarket 台海衝突機率", False, 0.0, 18.0, f"抓取失敗: {e}", error=str(e))


# ---------------------------------------------------------------------------
# 5. 資金外逃雙重價差 (滿分 12: 雙交易所 USDT 溢價 7 + TSM ADR 折溢價 5)
# ---------------------------------------------------------------------------
def score_usdt_premium(premium_pct: float) -> float:
    """premium_pct 為百分比數值，例如 2.5 代表 +2.5%。滿分 7 分。"""
    if premium_pct <= 1.0:
        return 0.0
    if premium_pct <= 3.0:
        return round(linear_scale(premium_pct, 1.0, 3.0, 0.0, 3.5), 2)
    return round(linear_scale(premium_pct, 3.0, 6.0, 3.5, 7.0), 2)


def score_tsm_adr_premium(premium_pct: float, drop_5d_pct: float = 0.0) -> float:
    """TSM ADR 常態相對台股 2330 溢價；轉負折價或 5 日溢價急縮代表外資撤離。滿分 5 分。"""
    score = 0.0
    if premium_pct < 0.0:
        if premium_pct >= -5.0:
            score = linear_scale(-premium_pct, 0.0, 5.0, 0.0, 3.0)
        else:
            score = linear_scale(-premium_pct, 5.0, 10.0, 3.0, 5.0)
    if drop_5d_pct >= 8.0:
        score = min(5.0, score + 2.0)
    return round(clamp(score, 0.0, 5.0), 2)


def parse_yf_closes(raw: str) -> tuple[float, list[float]]:
    data = json.loads(raw)
    res = data["chart"]["result"][0]
    price = float(res["meta"]["regularMarketPrice"])
    closes = [float(c) for c in (res["indicators"]["quote"][0].get("close") or []) if c is not None]
    return price, closes


def fetch_capital_flight() -> tuple[SourceResult, SourceResult]:
    try:
        twd_price, twd_closes = parse_yf_closes(http_get(URLS["yf_twd"]))
    except Exception as e:
        err = f"即期匯率 TWD=X 抓取失敗: {e}"
        return (
            SourceResult("雙交易所 USDT/TWD 溢價", False, 0.0, 7.0, err, error=str(e)),
            SourceResult("TSM ADR 折溢價", False, 0.0, 5.0, err, error=str(e)),
        )

    # 5a. MAX + BitoPro 雙交易所取較低溢價（避免單所故障誤報）
    ex_prices: dict[str, float] = {}
    ex_errors: list[str] = []
    try:
        ex_prices["MAX"] = float(json.loads(http_get(URLS["max_usdt_twd"]))["last"])
    except Exception as e:
        ex_errors.append(f"MAX:{e}")
    try:
        ex_prices["BitoPro"] = float(json.loads(http_get(URLS["bitopro_usdt_twd"]))["data"]["lastPrice"])
    except Exception as e:
        ex_errors.append(f"BitoPro:{e}")

    if ex_prices:
        ref_usdt = min(ex_prices.values())
        prem_pct = (ref_usdt / twd_price - 1.0) * 100.0
        s_usdt = score_usdt_premium(prem_pct)
        parts = " / ".join(f"{k}={v:.3f}" for k, v in ex_prices.items())
        note = " (單所降級)" if len(ex_prices) == 1 else ""
        res_usdt = SourceResult(
            name="雙交易所 USDT/TWD 溢價",
            ok=True,
            score=s_usdt,
            max_score=7.0,
            summary=f"{parts} vs 即期={twd_price:.3f} (保守溢價 {prem_pct:+.2f}%){note}",
            details={"prices": ex_prices, "spot_usd_twd": twd_price, "premium_pct": round(prem_pct, 3), "partial_errors": ex_errors},
        )
    else:
        res_usdt = SourceResult("雙交易所 USDT/TWD 溢價", False, 0.0, 7.0, f"雙交易所皆失敗: {'; '.join(ex_errors)}", error="; ".join(ex_errors))

    # 5b. TSM ADR vs 2330.TW (1 ADR = 5 股台股)
    try:
        tsm_price, tsm_closes = parse_yf_closes(http_get(URLS["yf_tsm"]))
        tw2330_price, tw2330_closes = parse_yf_closes(http_get(URLS["yf_2330"]))
        parity_usd = (tw2330_price * 5.0) / twd_price
        adr_prem_pct = (tsm_price / parity_usd - 1.0) * 100.0

        drop_5d_pct = 0.0
        n = min(len(tsm_closes), len(tw2330_closes), len(twd_closes))
        if n >= 5:
            old_parity = (tw2330_closes[-5] * 5.0) / twd_closes[-5]
            old_prem = (tsm_closes[-5] / old_parity - 1.0) * 100.0
            drop_5d_pct = max(0.0, old_prem - adr_prem_pct)

        s_tsm = score_tsm_adr_premium(adr_prem_pct, drop_5d_pct)
        res_tsm = SourceResult(
            name="TSM ADR 折溢價",
            ok=True,
            score=s_tsm,
            max_score=5.0,
            summary=f"TSM=${tsm_price:.2f} vs 5股2330=${parity_usd:.2f} (溢價 {adr_prem_pct:+.2f}%, 5日回落 {drop_5d_pct:.1f}%)",
            details={
                "tsm_usd": tsm_price,
                "tw2330_twd": tw2330_price,
                "parity_usd": round(parity_usd, 2),
                "adr_premium_pct": round(adr_prem_pct, 2),
                "drop_5d_pct": round(drop_5d_pct, 2),
            },
        )
    except Exception as e:
        res_tsm = SourceResult("TSM ADR 折溢價", False, 0.0, 5.0, f"抓取失敗: {e}", error=str(e))

    return res_usdt, res_tsm


# ---------------------------------------------------------------------------
# 彙整與燈號計算
# ---------------------------------------------------------------------------
def classify_band(score: float) -> tuple[str, str]:
    if score <= 20:
        return "GREEN", "常態灰色地帶，照常生活"
    if score <= 45:
        return "YELLOW", "單一維度升溫：核對護照效期、海外資金與備案"
    if score <= 70:
        return "ORANGE", "跨維度共振（臨戰前兆）：啟動個人預案，避免大額資金鎖在台灣"
    return "RED", "撤僑／空域禁令／斷網共振：實體離境窗口可能正以天計數關閉"


def run_all() -> dict[str, Any]:
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        f_us = ex.submit(fetch_us_advisory)
        f_jp = ex.submit(fetch_jp_mofa)
        f_uk = ex.submit(fetch_uk_fcdo)
        f_ca = ex.submit(fetch_ca_travel)
        f_faa = ex.submit(fetch_faa_restrictions)
        f_easa = ex.submit(fetch_easa_czib)
        f_jwc = ex.submit(fetch_lma_jwc)
        f_tpe = ex.submit(fetch_tpe_foreign_cancellations)
        f_ioda = ex.submit(fetch_ioda_tw)
        f_gps = ex.submit(fetch_gpsjam_tw)
        f_poly = ex.submit(fetch_polymarket)
        f_cap = ex.submit(fetch_capital_flight)

        us_res = f_us.result()
        jp_res = f_jp.result()
        uk_res = f_uk.result()
        ca_res = f_ca.result()
        faa_res = f_faa.result()
        easa_res = f_easa.result()
        jwc_res = f_jwc.result()
        tpe_res = f_tpe.result()
        ioda_res = f_ioda.result()
        gps_res = f_gps.result()
        poly_res = f_poly.result()
        usdt_res, tsm_res = f_cap.result()

    items = [
        us_res, jp_res, uk_res, ca_res,
        faa_res, easa_res, jwc_res,
        tpe_res, ioda_res, gps_res,
        poly_res,
        usdt_res, tsm_res,
    ]
    raw_score = round(sum(r.score for r in items if r.ok), 2)
    available_max = round(sum(r.max_score for r in items if r.ok), 2)
    failed = [r.name for r in items if not r.ok]

    normalized_score = round((raw_score / available_max) * 100.0, 2) if available_max > 0 else 0.0
    band, advice = classify_band(normalized_score)

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "score": normalized_score,
        "raw_score": raw_score,
        "available_max": available_max,
        "degraded": bool(failed),
        "failed_sources": failed,
        "band": band,
        "advice": advice,
        "categories": {
            "1_diplomatic": {
                "label": "1. 外交撤僑／旅遊警示",
                "score": round(us_res.score + jp_res.score + uk_res.score + ca_res.score, 2),
                "max_score": 25.0,
                "sources": [asdict(us_res), asdict(jp_res), asdict(uk_res), asdict(ca_res)],
            },
            "2_airspace_maritime": {
                "label": "2. 海空戰爭險與空域禁令",
                "score": round(faa_res.score + easa_res.score + jwc_res.score, 2),
                "max_score": 25.0,
                "sources": [asdict(faa_res), asdict(easa_res), asdict(jwc_res)],
            },
            "3_physical_infra": {
                "label": "3. 實體運作與基礎設施",
                "score": round(tpe_res.score + ioda_res.score + gps_res.score, 2),
                "max_score": 20.0,
                "sources": [asdict(tpe_res), asdict(ioda_res), asdict(gps_res)],
            },
            "4_prediction_market": {
                "label": "4. 預測市場隱含機率",
                "score": round(poly_res.score, 2),
                "max_score": 18.0,
                "sources": [asdict(poly_res)],
            },
            "5_capital_flight": {
                "label": "5. 資金外逃雙重價差",
                "score": round(usdt_res.score + tsm_res.score, 2),
                "max_score": 12.0,
                "sources": [asdict(usdt_res), asdict(tsm_res)],
            },
        },
    }


def load_last_score(history_path: Path) -> float | None:
    if not history_path.exists():
        return None
    lines = [ln.strip() for ln in history_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not lines:
        return None
    try:
        return float(json.loads(lines[-1])["score"])
    except Exception:
        return None


def print_report(report: dict[str, Any], prev_score: float | None = None) -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    delta = f" (較上次 {report['score'] - prev_score:+.2f})" if prev_score is not None else ""
    status = " [部分資料源異常 DEGRADED]" if report["degraded"] else ""
    print("=" * 76)
    print(f"台海危機早期預警指數  |  時間 (UTC): {report['timestamp_utc']}")
    print(f"總分: {report['score']:.1f} / 100{delta}   燈號: [{report['band']}]{status}")
    print(f"建議: {report['advice']}")
    if report["degraded"]:
        print(f"失敗來源 ({report['available_max']:.0f}/100 有效): {', '.join(report['failed_sources'])}")
    print("=" * 76)

    for cat in report["categories"].values():
        print(f"\n[{cat['label']}]  {cat['score']:.1f} / {cat['max_score']:.0f}")
        for src in cat["sources"]:
            tag = "OK  " if src["ok"] else "FAIL"
            print(f"  - ({tag}) {src['name']}: {src['score']:.1f}/{src['max_score']:.0f} | {src['summary']}")
            if src["name"] == "Polymarket 台海衝突機率" and src["ok"]:
                for m in src["details"].get("markets", [])[:4]:
                    print(f"          * {m['question']} -> {m['yes_prob']*100:.1f}% (量 ${m['volume_usd']:,}, 剩 {m['days_left']} 天)")

    print("\n" + "-" * 76)
    print("建議人工複核（未自動化質性來源）:")
    for label, url in MANUAL_CHECKS:
        print(f"  - {label}: {url}")
    print("-" * 76)


def main() -> int:
    parser = argparse.ArgumentParser(description="台海危機早期預警指數（公開 API 輕量工具）")
    parser.add_argument("--json", action="store_true", help="以 JSON 格式輸出")
    parser.add_argument("--save", action="store_true", help="將本次結果追加存到同目錄 history.jsonl")
    parser.add_argument("--history", default="history.jsonl", help="歷史紀錄檔路徑（預設 history.jsonl）")
    args = parser.parse_args()

    history_path = Path(args.history)
    if not history_path.is_absolute():
        history_path = Path(__file__).resolve().parent / history_path

    prev_score = load_last_score(history_path)
    report = run_all()

    if args.save:
        with history_path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(report, ensure_ascii=False) + "\n")

    if args.json:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8")
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print_report(report, prev_score)

    return 2 if report["degraded"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
