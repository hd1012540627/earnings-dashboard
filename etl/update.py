#!/usr/bin/env python3
"""財報季 ETL — yfinance (Yahoo Finance) → Supabase，或本機 JSON 供預覽。支援標普 500（sp500）與台灣 50（tw50）。

    python etl/update.py                          # 兩個指數都跑，寫入 Supabase（讀 .env）
    python etl/update.py --universe tw50          # 只跑台灣 50
    python etl/update.py --sink json              # 寫到 web/data/*.json（本機預覽）
    python etl/update.py --seasons 2026Q2         # 指定季別回補
    python etl/update.py --limit 40               # 每個指數只跑前 40 檔（測試）

每次執行（每個指數各自）：
  1. 成分股：標普 500 取 Wikipedia（GICS 板塊／子產業）；台灣 50 取 0050 持股（MoneyDJ）＋證交所產業別
  2. 追蹤季別：本季 + 前一季，已定稿（status=complete）的季別不再更新
  3. 每檔一次 Yahoo quoteSummary：EPS 實際／預估、季營收、下一季共識、股數
  4. 批次抓財報日曆：公布時點（依該市場交易時間判斷盤前／盤後）、去年同季 EPS
  5. 只對新公布的公司補抓季損益表（去年同季營收）
  6. 收盤價：公告前最後未受影響收盤 → 消化公告後第 2 個交易日，及相對基準指數（^GSPC／^TWII）超額
  7. 寫入；某季全數公布且股價窗口結束 → 定稿（complete），在 GitHub Actions 中會開 Issue 通知
  8. 台灣 50 另抓證交所最新月營收
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import math
import os
import random
import re
import sys
import time
from bisect import bisect_left, bisect_right
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import yfinance as yf
from yfinance.data import YfData

ROOT = Path(__file__).resolve().parent.parent
WIKI_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
MONEYDJ_0050 = "https://www.moneydj.com/ETF/X/Basic/Basic0007B.xdjhtm?etfid=0050.TW"
TWSE_REVENUE = "https://openapi.twse.com.tw/v1/opendata/t187ap05_L"   # 上市公司每月營業收入彙總表
TWSE_COMPANY = "https://openapi.twse.com.tw/v1/opendata/t187ap03_L"   # 上市公司基本資料（產業別代碼）
MOPS_MONTH = "https://mopsov.twse.com.tw/nas/t21/sii/t21sc03_{}_{}_{}.html"  # 公開資訊觀測站歷史月營收（上市；民國年_月_0 國內／_1 KY）
QS_URL = "https://query2.finance.yahoo.com/v10/finance/quoteSummary/{}"
VIZ_URL = "https://query1.finance.yahoo.com/v1/finance/visualization"
UA = "Mozilla/5.0 (Macintosh) earnings-dashboard/1.0 (python-requests)"
COMPLETE_GRACE_DAYS = 120  # 季別窗口結束後超過這麼多天，即使有公司未公布也視為定稿

SECTOR_ZH = {
    "Communication Services": "通訊服務", "Consumer Discretionary": "非必需消費", "Consumer Staples": "必需消費",
    "Energy": "能源", "Financials": "金融", "Health Care": "醫療保健", "Industrials": "工業",
    "Information Technology": "資訊科技", "Materials": "原物料", "Real Estate": "房地產", "Utilities": "公用事業",
}
TWSE_INDUSTRY = {  # 證交所產業別代碼（備援；優先用月營收資料裡的中文產業別）
    "01": "水泥工業", "02": "食品工業", "03": "塑膠工業", "04": "紡織纖維", "05": "電機機械", "06": "電器電纜",
    "08": "玻璃陶瓷", "09": "造紙工業", "10": "鋼鐵工業", "11": "橡膠工業", "12": "汽車工業", "14": "建材營造業",
    "15": "航運業", "16": "觀光餐旅", "17": "金融保險業", "18": "貿易百貨業", "20": "其他業", "21": "化學工業",
    "22": "生技醫療業", "23": "油電燃氣業", "24": "半導體業", "25": "電腦及週邊設備業", "26": "光電業",
    "27": "通信網路業", "28": "電子零組件業", "29": "電子通路業", "30": "資訊服務業", "31": "其他電子業",
    "32": "文化創意業", "33": "農業科技業", "35": "綠能環保", "36": "數位雲端", "37": "運動休閒", "38": "居家生活",
}

EARNINGS_COLS = [
    "universe", "season", "ticker", "is_primary", "weight", "status", "period_end", "fiscal_label",
    "report_at", "report_timing",
    "eps_actual", "eps_estimate", "eps_surprise_pct", "eps_result", "eps_year_ago",
    "rev_actual", "rev_estimate", "rev_surprise_pct", "rev_result", "rev_year_ago",
    "shares", "market_cap",
    "price_base_date", "price_end_date", "price_return", "spx_return", "excess_return", "price_final",
    "updated_at",
]
COMPANY_COLS = ["ticker", "name", "market", "sector", "sector_zh", "sub_industry", "cik", "updated_at"]
MEMBER_COLS = ["universe", "ticker", "weight", "is_primary", "in_index", "updated_at"]
SEASON_COLS = ["universe", "season", "label", "window_start", "window_end", "status", "total", "reported",
               "price_as_of", "completed_at", "updated_at"]
MONTHLY_COLS = ["ticker", "ym", "revenue", "revenue_prev_month", "revenue_last_year", "mom_pct", "yoy_pct",
                "cum_revenue", "cum_last_year", "cum_yoy_pct", "note", "updated_at"]
LOG_COLS = ["universe", "started_at", "finished_at", "status", "seasons", "tickers", "failed", "message"]

log = logging.getLogger("etl")


# ───────────────────────────── 季別 ─────────────────────────────
Q_OF_MONTH = {1: 4, 2: 1, 3: 1, 4: 1, 5: 2, 6: 2, 7: 2, 8: 3, 9: 3, 10: 3, 11: 4, 12: 4}


def _season_of_month(d: date) -> str:
    return f"{d.year - (1 if d.month == 1 else 0)}Q{Q_OF_MONTH[d.month]}"


def season_of_period(period_end: date) -> str:
    """財季結束日 → 財報季。2026Q3 = 季末落在 2026/08–10。52/53 週制季末常落在下月初，先往前推 7 天。"""
    return _season_of_month(period_end - timedelta(days=7))


def parse_season(s: str) -> tuple[int, int]:
    return int(s[:4]), int(s[5])


def shift_season(s: str, k: int) -> str:
    y, q = parse_season(s)
    i = y * 4 + (q - 1) + k
    return f"{i // 4}Q{i % 4 + 1}"


def season_window(s: str) -> tuple[date, date]:
    y, q = parse_season(s)
    sm = {1: 2, 2: 5, 3: 8, 4: 11}[q]
    em, ey = sm + 2, y
    if em > 12:
        em, ey = em - 12, ey + 1
    end = (date(ey, em, 1) + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    return date(y, sm, 1), end


def season_label(s: str) -> str:
    a, b = season_window(s)
    if a.year == b.year:
        return f"{a.year}/{a.month:02d}–{b.month:02d}"
    return f"{a.year}/{a.month:02d}–{b.year}/{b.month:02d}"


# ───────────────────────────── 小工具 ─────────────────────────────
def raw(v):
    return v.get("raw") if isinstance(v, dict) else v


def num(v):
    v = raw(v)
    if v is None or v == "":
        return None
    try:
        f = float(str(v).replace(",", "")) if isinstance(v, str) else float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def epoch_date(v):
    v = raw(v)
    return datetime.fromtimestamp(int(v), tz=timezone.utc).date() if v else None


def iso_date(v):
    if v is None:
        return None
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


def retry(fn, *a, tries=4, base=1.5, **k):
    for i in range(tries):
        try:
            return fn(*a, **k)
        except Exception as e:  # noqa: BLE001 — Yahoo 偶發 429/5xx
            if i == tries - 1:
                raise
            wait = base * (2 ** i) + random.random()
            log.debug("retry %s in %.1fs: %s", getattr(fn, "__name__", fn), wait, e)
            time.sleep(wait)


def chunks(seq, n):
    seq = list(seq)
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def http_get(url, **kw):
    r = requests.get(url, headers={"User-Agent": UA}, timeout=30, **kw)
    r.raise_for_status()
    return r


def load_env():
    p = ROOT / ".env"
    if not p.exists():
        return
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.split("#")[0].strip().strip('"').strip("'"))


def clean(v):
    """轉成 JSON 可序列化的值。"""
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, (datetime, pd.Timestamp)):
        return v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if hasattr(v, "item"):  # numpy scalar
        return clean(v.item())
    return v


def shape(row: dict, cols: list[str]) -> dict:
    return {c: clean(row.get(c)) for c in cols}


def now_iso():
    return datetime.now(timezone.utc).isoformat()


# ───────────────────────────── 儲存層 ─────────────────────────────
class SupabaseStore:
    def __init__(self, url: str, key: str):
        self.base = url.rstrip("/") + "/rest/v1"
        self.s = requests.Session()
        self.s.headers.update({"apikey": key, "Content-Type": "application/json"})
        if key.startswith("eyJ"):  # 舊版 JWT 金鑰；新版 sb_secret_… 只需 apikey 標頭
            self.s.headers["Authorization"] = f"Bearer {key}"

    def _get(self, table, params):
        out, off = [], 0
        while True:
            r = self.s.get(f"{self.base}/{table}", params=params,
                           headers={"Range-Unit": "items", "Range": f"{off}-{off + 999}"}, timeout=60)
            if r.status_code >= 300:
                raise RuntimeError(f"GET {table} {r.status_code}: {r.text[:300]}")
            rows = r.json()
            out += rows
            if len(rows) < 1000:
                return out
            off += 1000

    def _upsert(self, table, rows, on_conflict):
        for part in chunks(rows, 500):
            r = self.s.post(f"{self.base}/{table}", params={"on_conflict": on_conflict},
                            headers={"Prefer": "resolution=merge-duplicates,return=minimal"},
                            data=json.dumps(part), timeout=120)
            if r.status_code >= 300:
                raise RuntimeError(f"upsert {table} {r.status_code}: {r.text[:500]}")

    def load_companies(self):
        return self._get("companies", {"select": "*"})

    def load_members(self, universe):
        return self._get("index_members", {"select": "*", "universe": f"eq.{universe}"})

    def load_seasons(self, universe):
        return self._get("seasons", {"select": "*", "universe": f"eq.{universe}"})

    def load_earnings(self, universe, seasons):
        if not seasons:
            return []
        return self._get("earnings", {"select": "*", "universe": f"eq.{universe}",
                                      "season": f"in.({','.join(seasons)})"})

    def save(self, universe, companies, members, seasons, earnings, stale, monthly):
        self._upsert("companies", companies, "ticker")
        self._upsert("index_members", members, "universe,ticker")
        self._upsert("seasons", seasons, "universe,season")
        self._upsert("earnings", earnings, "universe,season,ticker")
        for season, tickers in stale.items():
            for part in chunks(sorted(tickers), 100):
                r = self.s.delete(f"{self.base}/earnings", params={
                    "universe": f"eq.{universe}", "season": f"eq.{season}", "ticker": f"in.({','.join(part)})"},
                    timeout=60)
                if r.status_code >= 300:
                    raise RuntimeError(f"delete stale {r.status_code}: {r.text[:300]}")
        if monthly:
            self._upsert("monthly_revenue", monthly, "ticker,ym")

    def log_run(self, rec):
        r = self.s.post(f"{self.base}/refresh_log", headers={"Prefer": "return=minimal"},
                        data=json.dumps(rec), timeout=60)
        if r.status_code >= 300:
            log.warning("refresh_log insert failed %s: %s", r.status_code, r.text[:300])


class JsonStore:
    """本機預覽用：把各表寫成 web/data/*.json。"""

    def __init__(self, d: Path):
        self.d = Path(d)
        self.d.mkdir(parents=True, exist_ok=True)

    def _read(self, name):
        p = self.d / f"{name}.json"
        return json.loads(p.read_text()) if p.exists() else []

    def _write(self, name, rows):
        (self.d / f"{name}.json").write_text(json.dumps(rows, ensure_ascii=False, separators=(",", ":")))

    def _merge(self, name, new, key):
        cur = {key(r): r for r in self._read(name)}
        cur.update({key(r): r for r in new})
        return list(cur.values())

    def load_companies(self):
        return self._read("companies")

    def load_members(self, universe):
        return [r for r in self._read("index_members") if r["universe"] == universe]

    def load_seasons(self, universe):
        return [r for r in self._read("seasons") if r["universe"] == universe]

    def load_earnings(self, universe, seasons):
        return [r for r in self._read("earnings") if r["universe"] == universe and r["season"] in seasons]

    def save(self, universe, companies, members, seasons, earnings, stale, monthly):
        self._write("companies", self._merge("companies", companies, lambda r: r["ticker"]))
        self._write("index_members", self._merge("index_members", members, lambda r: (r["universe"], r["ticker"])))
        self._write("seasons", self._merge("seasons", seasons, lambda r: (r["universe"], r["season"])))
        rows = self._merge("earnings", earnings, lambda r: (r["universe"], r["season"], r["ticker"]))
        rows = [r for r in rows if not (r["universe"] == universe and r["ticker"] in stale.get(r["season"], set()))]
        self._write("earnings", rows)
        if monthly:
            self._write("monthly_revenue", self._merge("monthly_revenue", monthly, lambda r: (r["ticker"], r["ym"])))

    def log_run(self, rec):
        rows = self._read("refresh_log")
        rec = dict(rec, id=(rows[-1]["id"] + 1 if rows else 1))
        self._write("refresh_log", (rows + [rec])[-50:])


# ───────────────────────────── 成分股 ─────────────────────────────
def load_sp500() -> list[dict]:
    df = pd.read_html(io.StringIO(retry(http_get, WIKI_URL).text), attrs={"id": "constituents"})[0]
    seen, out = set(), []
    for _, r in df.iterrows():
        cik = str(r["CIK"]).zfill(10)
        sector = str(r["GICS Sector"]).strip()
        out.append({
            "ticker": str(r["Symbol"]).strip().replace(".", "-"),
            "name": str(r["Security"]).strip(), "market": "US",
            "sector": sector, "sector_zh": SECTOR_ZH.get(sector, sector),
            "sub_industry": str(r["GICS Sub-Industry"]).strip(), "cik": cik,
            "is_primary": cik not in seen,  # 雙重股權（GOOGL/GOOG…）只算一次
            "weight": None,
        })
        seen.add(cik)
    if len(out) < 480:
        raise RuntimeError(f"S&P 500 成分股數量異常：{len(out)}")
    return out


_TWSE_REV: list[dict] | None = None


def twse_revenue_raw() -> list[dict]:
    global _TWSE_REV
    if _TWSE_REV is None:
        _TWSE_REV = retry(http_get, TWSE_REVENUE).json()
    return _TWSE_REV


def twse_industry() -> dict[str, str]:
    """股票代號 → 證交所產業別中文。"""
    out = {}
    try:
        for x in retry(http_get, TWSE_COMPANY).json():
            out[x["公司代號"].strip()] = TWSE_INDUSTRY.get(str(x.get("產業別", "")).strip().zfill(2), "其他業")
    except Exception as e:  # noqa: BLE001
        log.warning("證交所公司基本資料失敗：%s", e)
    try:
        for x in twse_revenue_raw():
            if x.get("產業別"):
                out[x["公司代號"].strip()] = x["產業別"].strip()
    except Exception as e:  # noqa: BLE001
        log.warning("證交所月營收（產業別）失敗：%s", e)
    return out


def load_tw50() -> list[dict]:
    r = retry(http_get, MONEYDJ_0050)
    r.encoding = r.apparent_encoding
    rows = re.findall(r"etfid=(\d{4,6})\.TW&back=0050\.TW'>([^<]+?)\(\d{4,6}\.TW\)</a></td><td[^>]*>([\d.]+)</td>", r.text)
    if len(rows) < 45:
        raise RuntimeError(f"0050 持股數量異常：{len(rows)}")
    ind = twse_industry()
    return [{
        "ticker": f"{code}.TW", "name": name.strip(), "market": "TW",
        "sector": ind.get(code), "sector_zh": ind.get(code, "其他業"), "sub_industry": None, "cik": None,
        "is_primary": True, "weight": float(w),
    } for code, name, w in rows]


def roc_ym(s: str) -> date:
    s = str(s).strip()
    return date(int(s[:-2]) + 1911, int(s[-2:]), 1)


def _monthly_row(code, ym, rev, prev, ly, mom, yoy, cum, cum_ly, cum_yoy, note) -> dict:
    pct = lambda v: (f / 100 if (f := num(v)) is not None else None)  # noqa: E731
    note = (str(note).strip() if note is not None else "")
    return {
        "ticker": f"{str(code).strip()}.TW", "ym": ym,
        "revenue": num(rev), "revenue_prev_month": num(prev), "revenue_last_year": num(ly),
        "mom_pct": pct(mom), "yoy_pct": pct(yoy),
        "cum_revenue": num(cum), "cum_last_year": num(cum_ly), "cum_yoy_pct": pct(cum_yoy),
        "note": None if note in ("", "-", "nan") else note, "updated_at": now_iso(),
    }


def fetch_tw_monthly(tickers: set[str]) -> list[dict]:
    """證交所開放資料：最新一個月的月營收（千元）。"""
    out = []
    for x in twse_revenue_raw():
        row = _monthly_row(
            x["公司代號"], roc_ym(x["資料年月"]),
            x.get("營業收入-當月營收"), x.get("營業收入-上月營收"), x.get("營業收入-去年當月營收"),
            x.get("營業收入-上月比較增減(%)"), x.get("營業收入-去年同月增減(%)"),
            x.get("累計營業收入-當月累計營收"), x.get("累計營業收入-去年累計營收"), x.get("累計營業收入-前期比較增減(%)"),
            x.get("備註"))
        if row["ticker"] in tickers:
            out.append(row)
    return out


_MOPS: dict[tuple[int, int], dict[str, dict]] = {}


def fetch_mops_month(y: int, m: int) -> dict[str, dict]:
    """公開資訊觀測站：某年月全體上市公司月營收（千元），含去年同月。"""
    if (y, m) not in _MOPS:
        out = {}
        for kind in (0, 1):  # 0 國內公司、1 外國企業（KY 股）
            try:
                r = retry(http_get, MOPS_MONTH.format(y - 1911, m, kind))
            except Exception as e:  # noqa: BLE001
                if kind == 0:
                    raise
                log.warning("MOPS %d/%d KY 月營收失敗：%s", y, m, e)
                continue
            r.encoding = "cp950"
            for df in pd.read_html(io.StringIO(r.text)):
                if df.shape[1] != 11:
                    continue
                for v in df.itertuples(index=False):
                    code = str(v[0]).strip()
                    if code.isdigit():
                        row = _monthly_row(code, date(y, m, 1), *v[2:11])
                        out[row["ticker"]] = row
        if len(out) < 500:
            raise RuntimeError(f"MOPS {y}/{m} 月營收筆數異常：{len(out)}")
        _MOPS[(y, m)] = out
    return _MOPS[(y, m)]


def fill_tw_quarter_revenue(rows) -> int:
    """台股：當季三個月的月營收加總 = 季營收（Yahoo 損益表常缺季）。與 Yahoo 季營收差距 3% 內才用來補去年同季。"""
    n = 0
    for r in rows:
        if r["status"] != "reported" or not r["period_end"] or (r["rev_actual"] is not None and r["rev_year_ago"] is not None):
            continue
        pe = iso_date(r["period_end"])
        if pe.month not in (3, 6, 9, 12):
            continue
        try:
            xs = [fetch_mops_month(pe.year, pe.month - k).get(r["ticker"]) for k in (2, 1, 0)]
        except Exception as e:  # noqa: BLE001
            log.warning("MOPS 月營收失敗：%s", e)
            return n
        if not all(x and x["revenue"] is not None and x["revenue_last_year"] is not None for x in xs):
            continue
        cur = sum(x["revenue"] for x in xs) * 1000
        ya = sum(x["revenue_last_year"] for x in xs) * 1000
        if r["rev_actual"] is None:
            r["rev_actual"], r["rev_year_ago"] = cur, ya
            n += 1
        elif r["rev_actual"] and abs(cur / r["rev_actual"] - 1) < 0.03:  # 金控等口徑不同的會被排除
            r["rev_year_ago"] = ya
            n += 1
    return n


# ───────────────────────────── 指數設定 ─────────────────────────────
UNIVERSES = {
    "sp500": {"name": "標普 500", "tz": ZoneInfo("America/New_York"), "open": 9.5, "close": 16.0,
              "benchmark": "^GSPC", "loader": load_sp500, "monthly": False},
    "tw50": {"name": "台灣 50", "tz": ZoneInfo("Asia/Taipei"), "open": 9.0, "close": 13.5,
             "benchmark": "^TWII", "loader": load_tw50, "monthly": True},
}


# ───────────────────────────── Yahoo ─────────────────────────────
def fetch_summary(sym: str) -> dict:
    j = YfData().get_raw_json(QS_URL.format(sym), params={
        "modules": "earnings,earningsTrend,calendarEvents,defaultKeyStatistics,price",
        "formatted": "false", "symbol": sym, "corsDomain": "finance.yahoo.com"})
    res = (j.get("quoteSummary") or {}).get("result") or []
    if not res:
        raise RuntimeError(f"empty quoteSummary for {sym}")
    r = res[0]
    earn = r.get("earnings") or {}
    quarters = []
    for q in (earn.get("earningsChart") or {}).get("quarterly") or []:
        quarters.append({
            "label": q.get("fiscalQuarter") or q.get("date"),
            "period_end": epoch_date(q.get("periodEndDate")),
            "actual": num(q.get("actual")), "estimate": num(q.get("estimate")),
            "reported_ts": raw(q.get("reportedDate")),
        })
    rev_by_label = {(q.get("fiscalQuarter") or q.get("date")): num(q.get("revenue"))
                    for q in (earn.get("financialsChart") or {}).get("quarterly") or []}
    trend = {}
    for t in (r.get("earningsTrend") or {}).get("trend") or []:
        if t.get("period") in ("0q", "+1q") and t.get("endDate"):
            ee, re_ = t.get("earningsEstimate") or {}, t.get("revenueEstimate") or {}
            trend[t["period"]] = {
                "end": iso_date(t["endDate"]),
                "eps": num(ee.get("avg")), "eps_ya": num(ee.get("yearAgoEps")),
                "rev": num(re_.get("avg")), "rev_ya": num(re_.get("yearAgoRevenue")),
            }
    cal = (r.get("calendarEvents") or {}).get("earnings") or {}
    ks, pr = r.get("defaultKeyStatistics") or {}, r.get("price") or {}
    return {
        "quarters": quarters,
        "rev_by_label": rev_by_label,
        # 與共識同口徑的季營收（financialsChart），以季末日為鍵，用來判斷損益表營收是否同口徑
        "fc_by_period": {q["period_end"]: rev_by_label.get(q["label"]) for q in quarters if q["period_end"]},
        "trend": trend,
        "next_ts": [raw(x) for x in cal.get("earningsDate") or [] if raw(x)],
        "shares": num(ks.get("impliedSharesOutstanding")) or num(ks.get("sharesOutstanding")),
        "market_cap": num(pr.get("marketCap")),
    }


def fetch_summaries(tickers, workers):
    out, failed = {}, []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(retry, fetch_summary, s): s for s in tickers}
        for i, f in enumerate(as_completed(futs), 1):
            s = futs[f]
            try:
                out[s] = f.result()
            except Exception as e:  # noqa: BLE001
                failed.append(s)
                log.warning("quoteSummary %s failed: %s", s, e)
            if i % 100 == 0:
                log.info("  quoteSummary %d/%d", i, len(tickers))
    return out, failed


def fetch_calendar(tickers, since: date, tz) -> dict[str, list[dict]]:
    """Yahoo 財報日曆（批次）：每檔的公布時間（換成該市場時區）、時點、EPS 預估／實際。"""
    out = defaultdict(list)
    fields = ["ticker", "startdatetime", "startdatetimetype", "epsestimate", "epsactual"]
    for part in chunks(tickers, 100):
        off = 0
        while True:
            body = {"sortType": "DESC", "entityIdType": "sp_earnings", "sortField": "startdatetime",
                    "includeFields": fields, "size": 250, "offset": off,
                    "query": {"operator": "and", "operands": [
                        {"operator": "gte", "operands": ["startdatetime", since.isoformat()]},
                        {"operator": "or", "operands": [{"operator": "eq", "operands": ["ticker", s]} for s in part]},
                    ]}}

            def call():
                r = YfData().post(VIZ_URL, body=body, params={"lang": "en-US", "region": "US"})
                if r.status_code != 200:
                    raise RuntimeError(f"calendar {r.status_code}: {r.text[:200]}")
                return r.json()["finance"]["result"][0]

            res = retry(call)
            docs = res.get("documents") or []
            rows = docs[0]["rows"] if docs else []
            cols = [c["id"] for c in docs[0]["columns"]] if docs else []
            for row in rows:
                d = dict(zip(cols, row))
                out[d["ticker"]].append({
                    "ts": pd.Timestamp(d["startdatetime"]).tz_convert(tz),
                    "timing": d.get("startdatetimetype"),
                    "est": num(d.get("epsestimate")), "act": num(d.get("epsactual")),
                })
            off += len(rows)
            if not rows or off >= res.get("total", 0):
                break
    for evs in out.values():
        evs.sort(key=lambda e: e["ts"])
    return out


def fetch_revenue_history(sym: str) -> dict[date, float]:
    df = yf.Ticker(sym).quarterly_income_stmt
    if df is None or df.empty:
        return {}
    for key in ("Total Revenue", "Operating Revenue"):
        if key in df.index:
            s = df.loc[key].dropna()
            return {pd.Timestamp(k).date(): float(v) for k, v in s.items()}
    return {}


def fetch_prices(tickers, start: date, benchmark: str) -> pd.DataFrame:
    frames = []
    for i, part in enumerate(chunks(sorted(tickers), 150)):
        if i == 0:
            part = part + [benchmark]
        df = retry(yf.download, part, start=start.isoformat(), auto_adjust=True,
                   progress=False, threads=True, multi_level_index=True)
        frames.append(df["Close"])
    close = pd.concat(frames, axis=1)
    close.index = pd.to_datetime(close.index).date
    return close.sort_index()


# ───────────────────────────── 計算 ─────────────────────────────
def norm_timing(ev_timing, ts, uni) -> str | None:
    """盤前 BMO／盤中 DMH／盤後 AMC，依該市場交易時間判斷。"""
    us = uni["tz"].key == "America/New_York"
    if ev_timing in ("BMO", "AMC") and us:
        return ev_timing
    if ts is None:
        return None
    if not us and (ev_timing == "TNS" or ts.tz_convert("UTC").strftime("%H:%M:%S") == "00:00:00"):
        return None  # 台股：Yahoo 只有日期（時間是預設值）→ 時點不明；股價窗口照盤前處理，涵蓋當天與隔天
    h = ts.hour + ts.minute / 60
    return "BMO" if h < uni["open"] else ("AMC" if h >= uni["close"] else "DMH")


def nearest(mapping: dict[date, float], d: date, tol: int):
    best = None
    for k, v in mapping.items():
        gap = abs((k - d).days)
        if gap <= tol and (best is None or gap < best[0]):
            best = (gap, v)
    return best[1] if best else None


def same_basis(hist: dict[date, float], fc: dict[date, float]) -> bool:
    """損益表 Total Revenue 與 Yahoo 共識口徑營收在重疊季別是否一致（資產管理、保險等常不同）。"""
    pairs = [(v, nearest(hist, p, 10)) for p, v in fc.items() if v]
    pairs = [(a, b) for a, b in pairs if b]
    return bool(pairs) and all(abs(a / b - 1) < 0.03 for a, b in pairs)


def blank_row(universe, season, member):
    return {c: None for c in EARNINGS_COLS} | {
        "universe": universe, "season": season, "ticker": member["ticker"], "status": "upcoming",
        "price_final": False, "is_primary": member["is_primary"], "weight": member.get("weight")}


def implied_season(d: date) -> str:
    """由公布日推估所屬財報季：公布日往前約 40 天 ≈ 財季結束日。"""
    return season_of_period(d - timedelta(days=40))


def report_event(evs: list[dict], period_end: date):
    """季末後 130 天內第一筆有實際 EPS 的日曆事件 = 這一季的公布。"""
    return next((e for e in evs if e["act"] is not None
                 and period_end < e["ts"].date() <= period_end + timedelta(days=130)), None)


def build_row(uni, universe, season, member, summ, evs, prev) -> dict:
    prev = prev or {}
    row = blank_row(universe, season, member)
    row["shares"], row["market_cap"] = summ["shares"], summ["market_cap"]

    done = [q for q in summ["quarters"] if q["period_end"] and q["actual"] is not None]
    q = next((q for q in done if season_of_period(q["period_end"]) == season), None)
    if q is not None:
        ev = report_event(evs, q["period_end"])
    else:
        # Yahoo 摘要缺這季（改財年、剛公布摘要未更新）→ 改用日曆中沒被其他季認領、且落在本季的那次公布
        claimed = {id(e) for qq in done if (e := report_event(evs, qq["period_end"]))}
        ev = next((e for e in evs if e["act"] is not None and id(e) not in claimed
                   and implied_season(e["ts"].date()) == season), None)

    if q is None and ev is None:
        if prev.get("status") == "reported":
            return dict(prev) | {"is_primary": member["is_primary"], "weight": member.get("weight")}
        return upcoming_row(row, season, summ, evs, prev, uni)

    row["status"] = "reported"
    if q is not None:
        row.update(period_end=q["period_end"], fiscal_label=q["label"], eps_actual=q["actual"], eps_estimate=q["estimate"])
    else:
        row.update(period_end=prev.get("period_end"), eps_actual=ev["act"], eps_estimate=ev["est"])
    if ev:
        ts = ev["ts"]
        row["report_timing"] = norm_timing(ev["timing"], ts, uni)
    elif q["reported_ts"]:
        ts = pd.Timestamp(int(q["reported_ts"]), unit="s", tz="UTC").tz_convert(uni["tz"])
        row["report_timing"] = norm_timing(None, ts, uni)
    else:
        ts = None
    row["report_at"] = ts.isoformat() if ts is not None else prev.get("report_at")
    if prev.get("status") == "reported" and prev.get("report_at") and prev.get("report_timing"):
        row["report_at"], row["report_timing"] = prev["report_at"], prev["report_timing"]
    # 去年同季 EPS：日曆中約一年前那次公布的實際 EPS；沒有就用公布前快照的 yearAgoEps
    ya = None
    if ts is not None:
        cands = [e for e in evs if e["act"] is not None and 300 <= (ts.date() - e["ts"].date()).days <= 430]
        if cands:
            ya = min(cands, key=lambda e: abs((ts.date() - e["ts"].date()).days - 365))["act"]
    row["eps_year_ago"] = ya if ya is not None else prev.get("eps_year_ago")
    row["rev_actual"] = (summ["rev_by_label"].get(q["label"]) if q else None) or prev.get("rev_actual")
    row["rev_year_ago"] = prev.get("rev_year_ago")
    row["rev_estimate"] = prev.get("rev_estimate")  # 公布前最後一次共識快照，公布後凍結
    if prev.get("status") == "reported" and prev.get("report_at") == row["report_at"]:
        for c in ("price_base_date", "price_end_date", "price_return", "spx_return", "excess_return", "price_final"):
            row[c] = prev.get(c)
    return row


def upcoming_row(row, season, summ, evs, prev, uni) -> dict:
    """尚未公布：記下最新共識（之後算營收 Surprise 的基準）與預計公布日。"""
    t = next((t for k in ("0q", "+1q") if (t := summ["trend"].get(k)) and season_of_period(t["end"]) == season), None)
    if t:
        row.update(period_end=t["end"], eps_estimate=t["eps"], eps_year_ago=t["eps_ya"],
                   rev_estimate=t["rev"], rev_year_ago=t["rev_ya"])
    for c in ("period_end", "eps_estimate", "eps_year_ago", "rev_estimate", "rev_year_ago"):
        if row[c] is None:
            row[c] = prev.get(c)
    pe = iso_date(row["period_end"])

    def in_season(d: date) -> bool:
        return pe < d <= pe + timedelta(days=130) if pe else implied_season(d) == season

    ev = next((e for e in evs if e["act"] is None and in_season(e["ts"].date())), None)
    if ev:
        row["report_at"], row["report_timing"] = ev["ts"].isoformat(), norm_timing(ev["timing"], ev["ts"], uni)
    elif summ["next_ts"]:
        ts = pd.Timestamp(int(summ["next_ts"][0]), unit="s", tz="UTC").tz_convert(uni["tz"])
        if in_season(ts.date()):
            row["report_at"] = ts.isoformat()
    return row


def has_coverage(r: dict) -> bool:
    """Yahoo 對這家公司這一季有任何資料（公布、預計日期或共識）。完全沒資料的不擋季別定稿。"""
    return r["status"] == "reported" or bool(r.get("report_at")) or r.get("eps_estimate") is not None


def finalize(row: dict):
    if row["status"] != "reported":
        for c in ("eps_surprise_pct", "eps_result", "rev_surprise_pct", "rev_result"):
            row[c] = None
        return
    a, e = row["eps_actual"], row["eps_estimate"]
    if a is not None and e is not None:
        row["eps_surprise_pct"] = (a - e) / abs(e) if e else None
        diff = a - round(e, 2)  # 以分比較：四捨五入後相同 = 符合預期
        row["eps_result"] = "meet" if abs(diff) < 0.005 else ("beat" if diff > 0 else "miss")
    ra, re_ = row["rev_actual"], row["rev_estimate"]
    if ra is not None and re_:
        row["rev_surprise_pct"] = ra / re_ - 1
        row["rev_result"] = "beat" if ra > re_ else ("miss" if ra < re_ else "meet")
    else:
        row["rev_surprise_pct"] = row["rev_result"] = None


def price_reaction(row: dict, close: pd.DataFrame, now_local: datetime, uni: dict):
    sym, bm = row["ticker"], uni["benchmark"]
    if sym not in close.columns or bm not in close.columns or not row["report_at"]:
        return
    s = close[sym].dropna()
    idx = close[bm].dropna()
    rd = pd.Timestamp(row["report_at"]).tz_convert(uni["tz"]).date()
    dates = list(s.index)
    # day1 = 第一個能反應消息的交易日：盤後公布 → 隔天；盤前／盤中 → 當天
    i1 = bisect_right(dates, rd) if row["report_timing"] == "AMC" else bisect_left(dates, rd)
    if i1 == 0 or i1 >= len(dates):
        if (now_local.date() - rd).days > 14:  # Yahoo 缺價（停牌、資料缺口）→ 放棄，避免整季卡在未定稿
            row["price_final"] = True
        return
    ib, ie = i1 - 1, i1 + 1  # 基準 = 公告前最後未受影響收盤；終點 = 第 2 個交易日收盤
    final = ie < len(dates)
    ie = min(ie, len(dates) - 1)
    end_d, base_d = dates[ie], dates[ib]
    if end_d == now_local.date() and now_local.hour + now_local.minute / 60 < uni["close"] + 0.5:
        final = False  # 今天尚未收盤
    p = float(s.iloc[ie] / s.iloc[ib] - 1)
    sb, se = idx.get(base_d), idx.get(end_d)
    m = float(se / sb - 1) if sb and se else None
    row.update(price_base_date=base_d, price_end_date=end_d, price_return=p, spx_return=m,
               excess_return=(p - m) if m is not None else None, price_final=bool(final))


def season_stats(rows: list[dict]) -> dict:
    """定稿通知用的摘要（與網頁相同口徑：主股權、排除 EPS Surprise 超過 ±100% 的獲利加總）。"""
    rep = [r for r in rows if r["is_primary"] and r["status"] == "reported"]
    res = [r for r in rep if r.get("eps_result")]
    share = lambda k: sum(r["eps_result"] == k for r in res) / len(res) if res else None  # noqa: E731

    def agg(rs, a, b):
        xs = [(a(r), b(r)) for r in rs]
        xs = [(x, y) for x, y in xs if x is not None and y is not None]
        sb = sum(y for _, y in xs)
        return (sum(x for x, _ in xs) - sb) / abs(sb) if xs and sb else None

    ok = [r for r in rep if not (r.get("eps_surprise_pct") is not None and abs(r["eps_surprise_pct"]) > 1)]
    mul = lambda x, y: x * y if x is not None and y is not None else None  # noqa: E731
    return {
        "beat": share("beat"), "meet": share("meet"), "miss": share("miss"),
        "surp": agg(ok, lambda r: mul(r["eps_actual"], r["shares"]), lambda r: mul(r["eps_estimate"], r["shares"])),
        "yoy_rev": agg(rep, lambda r: r["rev_actual"], lambda r: r["rev_year_ago"]),
        "yoy_eps": agg(ok, lambda r: mul(r["eps_actual"], r["shares"]), lambda r: mul(r["eps_year_ago"], r["shares"])),
    }


def notify_complete(universe: str, uni: dict, season_row: dict, rows: list[dict]):
    """在 GitHub Actions 中執行時，開一則 Issue 通知定稿（GitHub 會寄信給 repo 擁有者）。"""
    token, repo = os.environ.get("GITHUB_TOKEN"), os.environ.get("GITHUB_REPOSITORY")
    if not token or not repo:
        log.info("（非 GitHub Actions 環境，略過定稿通知）")
        return
    owner, name = repo.split("/", 1)
    st = season_stats(rows)
    f = lambda v: "—" if v is None else f"{v * 100:+.1f}%"  # noqa: E731
    g = lambda v: "—" if v is None else f"{v * 100:.1f}%"  # noqa: E731
    body = "\n".join([
        f"@{owner} {uni['name']} {season_row['season']}（財季結束月份 {season_row['label']}）已全數公布並定稿。",
        "",
        f"- 已公布：{season_row['reported']}/{season_row['total']} 家",
        f"- EPS 結果：超預期 {g(st['beat'])}、符合 {g(st['meet'])}、低於預期 {g(st['miss'])}",
        f"- 獲利 Surprise：{f(st['surp'])}",
        f"- 年增：營收 {f(st['yoy_rev'])}、獲利 {f(st['yoy_eps'])}",
        "",
        f"儀表板：https://{owner.lower()}.github.io/{name}/#{universe}",
    ])
    r = requests.post(f"https://api.github.com/repos/{repo}/issues", timeout=30,
                      headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
                      json={"title": f"{uni['name']} {season_row['season']} 財報季定稿", "body": body})
    log.info("定稿通知 Issue：%s", r.status_code if r.status_code >= 300 else r.json().get("html_url"))


# ───────────────────────────── 主流程 ─────────────────────────────
def make_store(sink: str):
    if sink == "json":
        return JsonStore(ROOT / "web" / "data")
    url, key = os.environ.get("SUPABASE_URL"), os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
    if not url or not key:
        sys.exit("缺少 SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY（放在 .env 或環境變數），或改用 --sink json")
    return SupabaseStore(url, key)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sink", choices=["supabase", "json"], default="supabase")
    ap.add_argument("--universe", default=",".join(UNIVERSES), help="逗號分隔：sp500,tw50（預設全部）")
    ap.add_argument("--seasons", help="逗號分隔季別，如 2026Q2,2026Q3（預設：本季+前一季中未定稿者）")
    ap.add_argument("--limit", type=int, help="每個指數只處理前 N 檔（測試用）")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)
    load_env()
    store = make_store(args.sink)

    errors = 0
    for universe in [u.strip() for u in args.universe.split(",") if u.strip()]:
        if universe not in UNIVERSES:
            sys.exit(f"未知的指數：{universe}（可用：{', '.join(UNIVERSES)}）")
        log.info("════ %s ════", UNIVERSES[universe]["name"])
        run = {"universe": universe, "started_at": now_iso(), "status": "running", "seasons": None,
               "tickers": 0, "failed": 0, "message": None, "finished_at": None}
        try:
            run_universe(universe, UNIVERSES[universe], args, store, run)
        except Exception as e:
            run.update(status="error", message=f"{type(e).__name__}: {e}"[:1000])
            log.exception("%s ETL failed", universe)
            errors += 1
        run["finished_at"] = now_iso()
        store.log_run(shape(run, LOG_COLS))
        log.info("done: %s", {k: run[k] for k in ("universe", "status", "seasons", "tickers", "failed", "message")})
    if errors:
        sys.exit(1)


def run_universe(universe: str, uni: dict, args, store, run):
    now_local = datetime.now(uni["tz"])
    today = now_local.date()

    # 1. 成分股
    stored_members = {m["ticker"]: m for m in store.load_members(universe)}
    stored_companies = {c["ticker"]: c for c in store.load_companies()}
    try:
        members = uni["loader"]()
    except Exception as e:  # noqa: BLE001
        if not stored_members:
            raise
        log.warning("成分股來源失敗，沿用資料庫名單：%s", e)
        members = [stored_companies[t] | m for t, m in stored_members.items() if m.get("in_index") and t in stored_companies]
    if args.limit:
        members = members[: args.limit]
    tickers = [m["ticker"] for m in members]
    by_ticker = {m["ticker"]: m for m in members}
    primary = {m["ticker"] for m in members if m["is_primary"]}
    log.info("成分股 %d 檔（%d 家公司）", len(tickers), len(primary))

    # 2. 追蹤季別
    stored_seasons = {s["season"]: s for s in store.load_seasons(universe)}
    if args.seasons:
        seasons = sorted(s.strip() for s in args.seasons.split(","))
    else:
        cur = _season_of_month(today)
        cand = {shift_season(cur, -1), cur} | {s for s, v in stored_seasons.items() if v.get("status") != "complete"}
        seasons = sorted(s for s in cand if stored_seasons.get(s, {}).get("status") != "complete")
    run["seasons"] = ",".join(seasons)
    log.info("追蹤季別：%s", seasons or "（無）")
    prev_rows = {(r["season"], r["ticker"]): r for r in store.load_earnings(universe, seasons)}

    rows: dict[tuple[str, str], dict] = {}
    failed: list[str] = []
    price_as_of = None
    if seasons:
        # 3. quoteSummary（每檔一次）
        t0 = time.time()
        summaries, failed = fetch_summaries(tickers, args.workers)
        if failed:  # Yahoo 偶發限流：停一下再慢慢補抓失敗的
            log.info("quoteSummary 失敗 %d 檔，30 秒後重試", len(failed))
            time.sleep(30)
            more, failed = fetch_summaries(failed, 2)
            summaries.update(more)
        log.info("quoteSummary 完成 %d 檔，失敗 %d（%.0fs）", len(summaries), len(failed), time.time() - t0)
        if len(failed) > max(5, 0.2 * len(tickers)):
            raise RuntimeError(f"Yahoo 限流：{len(failed)}/{len(tickers)} 檔抓不到，這次不寫入，下次排程再試")

        # 4. 財報日曆（批次）
        since = min(season_window(s)[0] for s in seasons) - timedelta(days=430)
        t0 = time.time()
        cal = fetch_calendar(tickers, since, uni["tz"])
        log.info("財報日曆 %d 檔 %d 筆（%.0fs）", len(cal), sum(map(len, cal.values())), time.time() - t0)

        # 5. 組列
        for season in seasons:
            for sym in tickers:
                prev = prev_rows.get((season, sym))
                if sym not in summaries:
                    rows[(season, sym)] = dict(prev) if prev else blank_row(universe, season, by_ticker[sym])
                    continue
                rows[(season, sym)] = build_row(uni, universe, season, by_ticker[sym], summaries[sym],
                                                cal.get(sym, []), prev)

        # 6. 新公布的公司補去年同季營收（及 Yahoo 摘要缺的當季營收）
        if uni["monthly"]:
            log.info("月營收補季營收 %d 檔", fill_tw_quarter_revenue(rows.values()))
        need = sorted({r["ticker"] for r in rows.values() if r["status"] == "reported"
                       and (r["rev_actual"] is None or r["rev_year_ago"] is None)})
        if need:
            t0 = time.time()
            hist = {}
            with ThreadPoolExecutor(max_workers=args.workers) as ex:
                futs = {ex.submit(retry, fetch_revenue_history, s): s for s in need}
                for f in as_completed(futs):
                    try:
                        hist[futs[f]] = f.result()
                    except Exception as e:  # noqa: BLE001
                        log.warning("income stmt %s failed: %s", futs[f], e)
            for r in rows.values():
                h = hist.get(r["ticker"])
                if r["status"] != "reported" or not h or not r["period_end"]:
                    continue
                pe = iso_date(r["period_end"])
                ya = nearest(h, pe - timedelta(days=365), 20)
                if r["rev_actual"] is None:  # 摘要沒有當季營收 → 當季與去年同季都用損益表（同口徑）
                    r["rev_actual"] = nearest(h, pe, 10)
                    if r["rev_year_ago"] is None:
                        r["rev_year_ago"] = ya
                elif r["rev_year_ago"] is None and same_basis(h, summaries.get(r["ticker"], {}).get("fc_by_period", {})):
                    r["rev_year_ago"] = ya
            log.info("損益表補抓 %d 檔（%.0fs）", len(need), time.time() - t0)

        # 7. 股價反應
        pending = [r for r in rows.values() if r["status"] == "reported" and r["report_at"] and not r.get("price_final")]
        if pending:
            start = min(pd.Timestamp(r["report_at"]).date() for r in pending) - timedelta(days=12)
            t0 = time.time()
            close = fetch_prices({r["ticker"] for r in pending}, start, uni["benchmark"])
            price_as_of = close.index.max()
            for r in pending:
                try:
                    price_reaction(r, close, now_local, uni)
                except Exception as e:  # noqa: BLE001
                    log.warning("price %s: %s", r["ticker"], e)
            log.info("股價 %d 檔，截至 %s（%.0fs）", len(pending), price_as_of, time.time() - t0)

        for r in rows.values():
            finalize(r)
            r["price_final"] = bool(r.get("price_final"))
            r["updated_at"] = now_iso()

    # 8. 季別狀態：全數公布且股價窗口都結束 → complete（定稿、凍結），之後只追新季
    season_rows, newly_complete = [], []
    for season in seasons:
        rs = [r for (s, t), r in rows.items() if s == season and t in primary]
        total = len(rs)
        reported = sum(r["status"] == "reported" for r in rs)
        all_in = all(r["status"] == "reported" for r in rs if has_coverage(r))
        prices_done = all(r.get("price_final") for r in rs if r["status"] == "reported")
        overdue = today > season_window(season)[1] + timedelta(days=COMPLETE_GRACE_DAYS)
        old = stored_seasons.get(season, {})
        complete = not args.limit and reported > 0 and ((all_in and prices_done) or overdue)
        srow = {
            "universe": universe, "season": season, "label": season_label(season),
            "window_start": season_window(season)[0], "window_end": season_window(season)[1],
            "status": "complete" if complete else "active",
            "total": total, "reported": reported,
            "price_as_of": price_as_of or old.get("price_as_of"),
            "completed_at": (old.get("completed_at") or now_iso()) if complete else None,
            "updated_at": now_iso(),
        }
        season_rows.append(srow)
        if complete and old.get("status") == "active" and (old.get("reported") or 0) > 0:  # 回補的季別不通知
            newly_complete.append((srow, rs))
        log.info("%s：已公布 %d/%d%s", season, reported, total, "（定稿）" if complete else "")

    # 9. 月營收（台股）
    monthly = []
    if uni["monthly"]:
        try:
            monthly = fetch_tw_monthly(set(tickers))
            have = {(m["ticker"], m["ym"]) for m in monthly}
            monthly += [x for d in _MOPS.values() for t, x in d.items()   # 補季營收時順便抓到的歷史月份
                        if t in set(tickers) and (t, x["ym"]) not in have]
            yms = sorted({m["ym"] for m in monthly})
            log.info("月營收 %d 家，資料年月 %s", len(monthly), ", ".join(map(str, yms)))
        except Exception as e:  # noqa: BLE001
            log.warning("月營收失敗：%s", e)

    # 10. 寫入
    ts = now_iso()
    company_rows = [m | {"updated_at": ts} for m in members]
    member_rows = [m | {"universe": universe, "in_index": True, "updated_at": ts} for m in members]
    stale = {}
    if not args.limit:
        current = set(tickers)
        member_rows += [m | {"in_index": False, "updated_at": ts}
                        for t, m in stored_members.items() if t not in current and m.get("in_index")]
        for season in seasons:
            gone = {t for (s, t) in prev_rows if s == season} - current
            if gone:
                stale[season] = gone
    store.save(universe,
               [shape(c, COMPANY_COLS) for c in company_rows],
               [shape(m, MEMBER_COLS) for m in member_rows],
               [shape(s, SEASON_COLS) for s in season_rows],
               [shape(r, EARNINGS_COLS) for r in rows.values()],
               stale,
               [shape(m, MONTHLY_COLS) for m in monthly])
    for srow, rs in newly_complete:
        try:
            notify_complete(universe, uni, srow, rs)
        except Exception as e:  # noqa: BLE001
            log.warning("定稿通知失敗：%s", e)
    run.update(status="ok" if not failed else "partial", tickers=len(tickers), failed=len(failed),
               message=(f"failed: {','.join(sorted(failed)[:40])}" if failed else None))


if __name__ == "__main__":
    main()
