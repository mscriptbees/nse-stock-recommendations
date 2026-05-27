import csv
import io
import os
import smtplib
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote_plus, urlparse
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from flask import Flask, request as flask_request
from google.cloud import firestore

# ── Config ────────────────────────────────────────────────────────────────────
SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
SMTP_USER = os.environ.get("GMAIL_USER")
SMTP_PASSWORD = os.environ.get("GMAIL_PASSWORD")
TO_EMAIL = os.environ.get("TO_EMAIL_GROUP")
MARKETAUX_API_TOKEN = os.environ.get("MARKETAUX_API_TOKEN")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")

IST = ZoneInfo("Asia/Kolkata")


class _LazyFirestore:
    """Defer firestore.Client() construction until first attribute access.
    Cloud Run's startup probe times out the container if module-level init
    does slow network I/O (ADC token fetch). Lazy init avoids that."""
    _client = None

    def __getattr__(self, name):
        if _LazyFirestore._client is None:
            _LazyFirestore._client = firestore.Client(database="testing-market-analysis-db")
        return getattr(_LazyFirestore._client, name)


db = _LazyFirestore()

# NSE endpoints
NSE_500_URL = "https://archives.nseindia.com/content/indices/ind_nifty500list.csv"
BHAVCOPY_URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{ddmmyyyy}.csv"
INDEX_URL = "https://nsearchives.nseindia.com/content/indices/ind_close_all_{ddmmyyyy}.csv"
NSE_HOME_URL = "https://www.nseindia.com/"
FII_DII_URL = "https://www.nseindia.com/api/fiidiiTradeReact"
NSE_EARNINGS_URL = "https://www.nseindia.com/api/event-calendar?index=equities"
NSE_ASM_LONG_URL  = "https://nsearchives.nseindia.com/content/equities/ASM_long_term.csv"
NSE_ASM_SHORT_URL = "https://nsearchives.nseindia.com/content/equities/ASM_short_term.csv"
NSE_GSM_URL       = "https://nsearchives.nseindia.com/content/equities/gsm_securities.csv"
MARKETAUX_URL     = "https://api.marketaux.com/v1/news/all"
GOOGLE_NEWS_RSS   = "https://news.google.com/rss/search?q={q}&hl=en-IN&gl=IN&ceid=IN:en"

NSE_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"),
    "Accept": "text/csv,application/csv,*/*",
    "Referer": "https://www.nseindia.com/",
}

UNIVERSE_CACHE = Path("/tmp/nifty500.csv")
UNIVERSE_TTL_SECONDS = 7 * 24 * 3600

# ── Strategy params (1W–1M swing, 9/20 EMA momentum) ─────────────────────────
MIN_HISTORY = 100               # enough for 50DMA + 20EMA warm-up
MOMENTUM_DAYS = 21              # 1-month return for ranking
EXTENSION_THRESHOLD = 0.03      # >3% above 20EMA starts to penalize entries (earlier cool-off)
EXTENSION_PENALTY = 2.0
MIN_TURNOVER_INR = 5_00_00_000  # ₹5 crore
TURNOVER_WINDOW = 20
ATR_WINDOW = 14
ATR_SL_MULT = 1.5
ATR_TGT_WEEK_MULT = 2.0
ATR_TGT_MONTH_MULT = 4.0
TOP_N = 15

# ── Bootstrap params ──────────────────────────────────────────────────────────
TARGET_HISTORY_DAYS = 280   # ≥ MIN_HISTORY with buffer for non-trading days
MAX_FETCH_WORKERS = 8
FETCH_TIME_BUDGET_S = 360   # leave ~3 min for the rest of the run

# ── Macro / sector params ────────────────────────────────────────────────────
SECTOR_INDICES = [
    "Nifty Bank", "Nifty IT", "Nifty Auto", "Nifty Metal", "Nifty Pharma",
    "Nifty FMCG", "Nifty Energy", "Nifty Realty", "Nifty Media",
    "Nifty PSU Bank", "Nifty Private Bank", "Nifty Financial Services",
    "Nifty Healthcare Index", "Nifty Consumer Durables", "Nifty Oil & Gas",
    "Nifty Infrastructure",
]
VIX_LOW = 14.0      # below this = complacency = bullish for swing
VIX_HIGH = 20.0     # above this = stressed market, tighten/sit out
BREADTH_STRONG = 0.60  # >60% of universe above 50DMA = healthy
BREADTH_WEAK = 0.40
FII_5D_BULL_CR = 2000   # ₹2000Cr net buy over 5d = tailwind
FII_5D_BEAR_CR = -2000

# ── News / calendar params ────────────────────────────────────────────────────
EARNINGS_EXCLUSION_DAYS = 7    # don't enter a swing within N calendar days of earnings
NEWS_SENTIMENT_POS = 0.30      # ≥ this = positive (green)
NEWS_SENTIMENT_NEG = -0.30     # ≤ this = negative (red)
SENTIMENT_FETCH_DEPTH = 15     # check sentiment for top N filtered candidates
SENTIMENT_PENALTY_WEIGHT = 0.10  # max ±0.10 to raw_score (≈ ±10pp return-equivalent)
SENTIMENT_FILTER_THRESHOLD = -0.50  # avg sentiment ≤ this = dropped entirely
MARKETAUX_BATCH_SIZE = 3       # free-tier limit: 3 symbols per request
MARKETAUX_ARTICLE_LIMIT = 3    # free-tier limit: 3 articles per request
MARKETAUX_SUFFIXES = (".NS",)  # Marketaux uses Yahoo-style .NS for NSE-listed Indian equities
NEWS_LOOKBACK_HOURS = 72       # only consider articles published within this window (3 days)
MARKETAUX_MIN_MATCH_SCORE = 0   # API-side floor (0 = off). Raise once you confirm news flows in.
NEWS_LOCAL_MIN_MATCH_SCORE = 30 # Post-fetch floor — drops generic roundups where the stock is barely mentioned.
NEWS_TITLE_BLACKLIST = (
    # Market roundup / pre-open / post-close summaries
    "ahead of market", "top stocks", "stocks to watch", "stocks in news",
    "stocks in focus", "stocks that moved", "closing bell", "opening bell",
    "market today", "market wrap", "market live", "market roundup", "market closed",
    "biggest gainers", "biggest losers", "weekly market", "daily market",
    "morning brief", "evening brief", "f&o expiry", "fii dii",
    "nifty closes", "sensex closes", "things you need to know", "decide stock market",
    # SEO spam patterns — sites that auto-generate per-symbol pages
    "share news today", "share latest news", "share price today",
    "share latest news", "stock price today", "share market news",
    "stock news today", "latest news today", "result today", "live updates",
    "share price live", "stock price live",
)

# Junk-domain blocklist — pure SEO-farm sources that generate per-symbol pages.
NEWS_DOMAIN_BLACKLIST = (
    "fathomjournal.org",
    "scanx.trade",
    "tradebrains.in",        # mix of quality + spam; drop until vetted
    "moneyworks4me.com",
    "stockedge.com",
    "screener.in",           # data site, not news
)

# Whitelist of trusted Indian financial news domains. Disabled by default to maximize
# coverage; re-enable (uncomment list) once you've confirmed news flows in.
MARKETAUX_DOMAINS = ()  # e.g. ("livemint.com", "economictimes.indiatimes.com", "business-standard.com", "moneycontrol.com", "reuters.com")

# Per-domain trust weights for sentiment aggregation. Unknown sources fall back to default.
SOURCE_WEIGHTS = {
    "reuters.com": 1.0,
    "business-standard.com": 1.0,
    "bloombergquint.com": 0.9,
    "livemint.com": 0.9,
    "economictimes.indiatimes.com": 0.9,
    "thehindubusinessline.com": 0.9,
    "moneycontrol.com": 0.8,
    "financialexpress.com": 0.8,
    "businesstoday.in": 0.7,
    "ndtv.com": 0.7,
}
SOURCE_WEIGHT_DEFAULT = 0.5

# Sentiment momentum: look back N trading days for delta-sentiment ranking.
SENTIMENT_HISTORY_DAYS = 3
SENTIMENT_HISTORY_COLL = "news_sentiment"
SENTIMENT_MOMENTUM_WEIGHT = 0.05  # half-weight of absolute sentiment; delta is noisier
MORNING_TOP_N = 15
MORNING_GOOGLE_FALLBACK_LIMIT = 40  # bound RSS fallback volume in the morning run

# ── Overnight proxies (morning brief only) ───────────────────────────────────
# NSE opens at 9:15 IST. By 8:30 AM (morning-brief time), no Indian price data
# is fresh, but overnight global markets + ADRs have already closed in NY.
# These act as a directional read for the pre-open hour.
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"

# Global indices / commodities / currency. Order = display order.
OVERNIGHT_PROXY_TICKERS = [
    ("^GSPC",  "S&P 500"),
    ("^IXIC",  "Nasdaq"),
    ("YM=F",   "Dow Fut"),
    ("CL=F",   "WTI Crude"),
    ("INR=X",  "USD/INR"),
]

# NSE symbol → US-listed ADR ticker. Limited universe — most Indian ADRs
# delisted after 2023. These five trade in NYSE during India's overnight.
NSE_ADR_MAP = {
    "INFY":      "INFY",
    "WIPRO":     "WIT",
    "HDFCBANK":  "HDB",
    "ICICIBANK": "IBN",
    "DRREDDY":   "RDY",
}

# ── Sector membership (for diversification flag) ─────────────────────────────
# Built from the Industry column of NSE's ind_nifty500list.csv — 100% coverage
# vs the previous approach (16 dedicated sector indices) which only covered
# ~200 large-cap stocks and dumped everything else into "Other".
SECTOR_MEMBERS_CACHE = Path("/tmp/nse_industry_memberships.json")
SECTOR_MEMBERS_TTL_S = 7 * 24 * 3600   # 7 days (industry classification rarely changes)

# Concentration alert thresholds
SECTOR_CONC_WARN = 0.30   # ≥ 30% of picks in one sector → amber warning
SECTOR_CONC_CRIT = 0.50   # ≥ 50% → red banner

# Soft sector cap — enforced during pick selection. Set to 99 to effectively disable.
MAX_PICKS_PER_SECTOR = 3  # at most N picks from any one sector; "Other" bucket exempt

# Correlated sector macro-buckets — NSE's Industry column is too granular (e.g.,
# "Private Sector Bank" and "PSU Bank" both crash on the same RBI / credit event).
# Stocks within a bucket share a common risk factor, so we cap at the bucket level.
CORRELATED_SECTOR_GROUPS: dict[str, list[str]] = {
    "Banking & Finance": [
        "bank", "financial services", "housing finance", "microfinance",
        "nbfc", "small finance", "payment", "insurance",
    ],
    "IT & Technology": [
        "software", "information technology", "it services", "tech",
        "computer", "data processing",
    ],
    "Energy & Commodities": [
        "oil", "gas", "petroleum", "coal", "mining", "metal", "steel",
        "aluminium", "copper", "zinc", "power",
    ],
    "Consumer & Retail": [
        "fmcg", "consumer goods", "retail", "textile", "apparel", "footwear",
        "personal care", "household", "food",
    ],
    "Pharma & Healthcare": [
        "pharma", "health", "hospital", "diagnostic", "biotech", "drug",
    ],
    "Auto & Ancillaries": [
        "automobile", "auto", "tyre", "vehicle",
    ],
    "Infrastructure & Capital Goods": [
        "construction", "cement", "infrastructure", "capital goods",
        "engineering", "defence",
    ],
    "Real Estate": [
        "real estate", "realty",
    ],
    "Media & Telecom": [
        "media", "telecom", "entertainment", "broadcasting",
    ],
}

# Per-macro-bucket cap overrides. Highly correlated groups get a tighter limit.
# Buckets not listed here fall back to MAX_PICKS_PER_SECTOR.
SECTOR_CUSTOM_CAPS: dict[str, int] = {
    "Banking & Finance": 2,   # RBI / credit events hit all banks simultaneously
    "IT & Technology":   2,   # US macro / visa news hits TCS / INFY / WIPRO together
}

# Minimum distinct macro-sector buckets required in the final published picks.
# If fewer qualify, the diversity enforcer backfills from the next-best candidate
# in an uncovered bucket (replacing the weakest current pick).
MIN_DISTINCT_SECTORS = 6

# ── Embedded fallback (used only if NSE 500 list fetch fails) ─────────────────
FALLBACK_UNIVERSE = [
    "RELIANCE", "HDFCBANK", "ICICIBANK", "INFY", "TCS", "BHARTIARTL", "ITC",
    "LT", "SBIN", "AXISBANK", "KOTAKBANK", "HINDUNILVR", "BAJFINANCE",
    "MARUTI", "ASIANPAINT", "SUNPHARMA", "TITAN", "ULTRACEMCO", "WIPRO",
    "HCLTECH", "M&M", "NTPC", "POWERGRID", "ONGC", "TATAMOTORS", "TATASTEEL",
    "JSWSTEEL", "NESTLEIND", "ADANIENT", "ADANIPORTS", "COALINDIA", "BAJAJFINSV",
    "HDFCLIFE", "SBILIFE", "TECHM", "INDUSINDBK", "DRREDDY", "CIPLA",
    "GRASIM", "HINDALCO", "EICHERMOT", "HEROMOTOCO", "BAJAJ-AUTO", "BPCL",
    "BRITANNIA", "TATACONSUM", "APOLLOHOSP", "SHRIRAMFIN", "TRENT",
]


# ── Universe ──────────────────────────────────────────────────────────────────

def _parse_universe_csv(text: str) -> list[str]:
    reader = csv.DictReader(io.StringIO(text))
    out = []
    for row in reader:
        sym = (row.get("Symbol") or row.get("SYMBOL") or "").strip()
        if sym:
            out.append(sym)
    return out


def load_universe() -> list[str]:
    """NIFTY 500 symbols (without .NS suffix). Cached weekly in /tmp."""
    if UNIVERSE_CACHE.exists():
        age = time.time() - UNIVERSE_CACHE.stat().st_mtime
        if age < UNIVERSE_TTL_SECONDS:
            symbols = _parse_universe_csv(UNIVERSE_CACHE.read_text())
            if symbols:
                return symbols
    try:
        resp = requests.get(NSE_500_URL, headers=NSE_HEADERS, timeout=15)
        resp.raise_for_status()
        symbols = _parse_universe_csv(resp.text)
        if symbols:
            UNIVERSE_CACHE.write_text(resp.text)
            return symbols
    except Exception as e:
        print(f"[universe] fetch failed: {e}; using fallback")
    return list(FALLBACK_UNIVERSE)


# ── Bhavcopy fetch ────────────────────────────────────────────────────────────

def _fetch_bhavcopy(d: date) -> dict | None:
    """Return {symbol: {close, volume, turnover_inr}} or None on 404/error."""
    url = BHAVCOPY_URL.format(ddmmyyyy=d.strftime("%d%m%Y"))
    try:
        resp = requests.get(url, headers=NSE_HEADERS, timeout=20)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        df = pd.read_csv(io.StringIO(resp.text))
    except Exception as e:
        print(f"[bhavcopy {d}] error: {e}")
        return None

    df.columns = df.columns.str.strip()
    if "SERIES" not in df.columns or "SYMBOL" not in df.columns:
        return None
    df["SERIES"] = df["SERIES"].astype(str).str.strip()
    df = df[df["SERIES"] == "EQ"]
    if df.empty:
        return None

    df["SYMBOL"] = df["SYMBOL"].astype(str).str.strip()
    out = {}
    for _, row in df.iterrows():
        try:
            close = float(row["CLOSE_PRICE"])
            vol = float(row["TTL_TRD_QNTY"])
            turnover_lacs = float(row.get("TURNOVER_LACS", 0))
            out[row["SYMBOL"]] = {
                "c": round(close, 2),
                "v": int(vol),
                "t": round(turnover_lacs * 1e5, 0),  # lacs → rupees
                "h": round(float(row.get("HIGH_PRICE", close)), 2),
                "l": round(float(row.get("LOW_PRICE",  close)), 2),
            }
        except (ValueError, TypeError):
            continue
    return out


def _fetch_indices(d: date) -> dict | None:
    """Return {'nifty': float, 'vix': float | None, 'sectors': {name: close}} or None."""
    url = INDEX_URL.format(ddmmyyyy=d.strftime("%d%m%Y"))
    try:
        resp = requests.get(url, headers=NSE_HEADERS, timeout=20)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        df = pd.read_csv(io.StringIO(resp.text))
    except Exception as e:
        print(f"[index {d}] error: {e}")
        return None

    df.columns = df.columns.str.strip()
    if "Index Name" not in df.columns or "Closing Index Value" not in df.columns:
        return None
    df["Index Name"] = df["Index Name"].astype(str).str.strip()

    def _val(name: str):
        row = df[df["Index Name"].str.lower() == name.lower()]
        if row.empty:
            return None
        try:
            return float(row["Closing Index Value"].iloc[0])
        except (ValueError, TypeError):
            return None

    nifty = _val("Nifty 50")
    if nifty is None:
        return None
    vix = _val("India VIX")
    sectors = {}
    for s in SECTOR_INDICES:
        v = _val(s)
        if v is not None:
            sectors[s] = round(v, 2)
    return {"nifty": round(nifty, 2), "vix": round(vix, 2) if vix is not None else None,
            "sectors": sectors}


def _fetch_fii_dii() -> dict | None:
    """Best-effort fetch of *latest* FII/DII cash net (₹ Cr).
    NSE blocks cloud IPs frequently; on failure returns None and caller logs."""
    try:
        s = requests.Session()
        s.headers.update(NSE_HEADERS)
        s.get(NSE_HOME_URL, timeout=10)  # prime cookies
        r = s.get(FII_DII_URL, timeout=15)
        r.raise_for_status()
        data = r.json()
        if not isinstance(data, list):
            return None
        out = {}
        for row in data:
            cat = str(row.get("category", "")).upper()
            try:
                net = float(row.get("netValue", 0))
            except (TypeError, ValueError):
                continue
            if "FII" in cat or "FPI" in cat:
                out["fii_net_cr"] = round(net, 2)
            elif "DII" in cat:
                out["dii_net_cr"] = round(net, 2)
        return out or None
    except Exception as e:
        print(f"[fii/dii] fetch failed: {e}")
        return None


def _fetch_earnings_calendar() -> dict:
    """Return {SYMBOL: next upcoming results date}. Best-effort; empty on failure."""
    try:
        s = requests.Session()
        s.headers.update(NSE_HEADERS)
        s.get(NSE_HOME_URL, timeout=10)  # prime cookies
        r = s.get(NSE_EARNINGS_URL, timeout=15)
        r.raise_for_status()
        data = r.json()
    except Exception as e:
        print(f"[earnings] fetch failed: {e}")
        return {}

    today = datetime.now(IST).date()
    out: dict[str, date] = {}
    for ev in data if isinstance(data, list) else []:
        sym = str(ev.get("symbol", "")).strip().upper()
        if not sym:
            continue
        purpose = str(ev.get("purpose", "")).lower()
        if "result" not in purpose:
            continue
        d_raw = ev.get("date") or ev.get("BM_DT") or ""
        d_parsed = None
        for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d"):
            try:
                d_parsed = datetime.strptime(d_raw, fmt).date()
                break
            except (ValueError, TypeError):
                continue
        if d_parsed is None or d_parsed < today:
            continue
        if sym not in out or d_parsed < out[sym]:
            out[sym] = d_parsed
    return out


def _fetch_sector_memberships() -> dict:
    """Return {industry: set of NSE symbols} from the NIFTY 500 CSV's Industry column.
    100% coverage for stocks in NIFTY 500. Cached 7 days on disk."""
    import json as _json
    if SECTOR_MEMBERS_CACHE.exists():
        try:
            age = time.time() - SECTOR_MEMBERS_CACHE.stat().st_mtime
            if age < SECTOR_MEMBERS_TTL_S:
                raw = _json.loads(SECTOR_MEMBERS_CACHE.read_text(encoding="utf-8"))
                return {k: set(v) for k, v in raw.items()}
        except Exception as e:
            print(f"[sector-members] cache read failed: {e}")

    print("[sector-members] building from NIFTY 500 Industry column...")
    # Re-use the universe CSV (already cached for the universe loader)
    text: str | None = None
    if UNIVERSE_CACHE.exists():
        age = time.time() - UNIVERSE_CACHE.stat().st_mtime
        if age < UNIVERSE_TTL_SECONDS:
            try:
                text = UNIVERSE_CACHE.read_text(encoding="utf-8")
            except Exception:
                pass
    if text is None:
        try:
            resp = requests.get(NSE_500_URL, headers=NSE_HEADERS, timeout=15)
            resp.raise_for_status()
            text = resp.text
            UNIVERSE_CACHE.write_text(text, encoding="utf-8")
        except Exception as e:
            print(f"[sector-members] universe fetch failed: {e}")
            return {}

    reader = csv.DictReader(io.StringIO(text))
    out: dict[str, set] = {}
    for row in reader:
        sym = (row.get("Symbol") or row.get("SYMBOL") or "").strip().upper()
        ind = (row.get("Industry") or row.get("INDUSTRY") or "").strip()
        if sym and ind:
            out.setdefault(ind, set()).add(sym)

    total = sum(len(v) for v in out.values())
    print(f"[sector-members] {len(out)} industries covering {total} stocks")
    if out:
        try:
            SECTOR_MEMBERS_CACHE.parent.mkdir(parents=True, exist_ok=True)
            SECTOR_MEMBERS_CACHE.write_text(
                _json.dumps({k: sorted(v) for k, v in out.items()}),
                encoding="utf-8",
            )
        except Exception as e:
            print(f"[sector-members] cache write failed: {e}")
    return out


def _pick_primary_sector(symbol: str, memberships: dict) -> str:
    """Return the industry for `symbol`. 'Other' only if not in NIFTY 500 universe."""
    sym_u = symbol.upper()
    for industry, members in memberships.items():
        if sym_u in members:
            return industry
    return "Other"


def _resolve_macro_sector(industry: str) -> str:
    """Map a raw NSE Industry string → its correlated macro-bucket name.
    Returns the raw industry unchanged if no bucket matches (treated as
    a standalone sector — still subject to MAX_PICKS_PER_SECTOR)."""
    if not industry or industry == "Other":
        return "Other"
    ind_lower = industry.lower()
    for bucket, keywords in CORRELATED_SECTOR_GROUPS.items():
        if any(kw in ind_lower for kw in keywords):
            return bucket
    return industry


def compute_sector_concentration(picks: list[dict], memberships: dict) -> list[tuple[str, int]]:
    """Return [(sector, count)] sorted by count desc."""
    counts: dict[str, int] = {}
    for p in picks:
        sec = _pick_primary_sector(p["symbol"], memberships)
        counts[sec] = counts.get(sec, 0) + 1
    return sorted(counts.items(), key=lambda x: x[1], reverse=True)


def apply_sector_cap(picks: list[dict], memberships: dict,
                     max_per_sector: int = MAX_PICKS_PER_SECTOR
                     ) -> tuple[list[dict], int, dict]:
    """Walk `picks` in ranking order and keep at most the per-bucket cap from each
    correlated macro-bucket. Per-bucket caps in SECTOR_CUSTOM_CAPS override the
    default max_per_sector. 'Other' bucket is exempt.

    Each kept pick is annotated with 'primary_sector' (raw NSE industry) and
    'macro_sector' (correlated bucket) for downstream display and diversity checks.

    Empty memberships → no cap applied (graceful fallback).
    max_per_sector ≥ 99 effectively disables the cap.
    """
    if max_per_sector <= 0 or max_per_sector >= 99 or not memberships:
        return list(picks), 0, {}
    seen: dict[str, int] = {}
    skipped_by: dict[str, int] = {}
    kept: list[dict] = []
    for p in picks:
        raw_sec = _pick_primary_sector(p["symbol"], memberships)
        macro_sec = _resolve_macro_sector(raw_sec)
        if macro_sec == "Other":
            p.setdefault("primary_sector", raw_sec)
            p["macro_sector"] = "Other"
            kept.append(p)
            continue
        cap = SECTOR_CUSTOM_CAPS.get(macro_sec, max_per_sector)
        n = seen.get(macro_sec, 0)
        if n >= cap:
            skipped_by[macro_sec] = skipped_by.get(macro_sec, 0) + 1
            continue
        seen[macro_sec] = n + 1
        p["primary_sector"] = raw_sec
        p["macro_sector"] = macro_sec
        kept.append(p)
    return kept, sum(skipped_by.values()), skipped_by


def ensure_sector_diversity(
    top_picks: list[dict],
    full_pool: list[dict],
    memberships: dict,
    n_pub: int,
    min_sectors: int = MIN_DISTINCT_SECTORS,
) -> tuple[list[dict], int]:
    """Guarantee `min_sectors` distinct macro-buckets in `top_picks`.

    If fewer than `min_sectors` buckets are covered, the weakest (last-ranked)
    pick is swapped for the highest-ranked candidate from an uncovered bucket.
    Returns (final_picks, n_swapped_in).
    """
    if not memberships or min_sectors <= 0:
        return top_picks, 0

    def _bucket(p: dict) -> str:
        if "macro_sector" in p:
            return p["macro_sector"]
        raw = _pick_primary_sector(p["symbol"], memberships)
        return _resolve_macro_sector(raw)

    covered = {_bucket(p) for p in top_picks if _bucket(p) != "Other"}
    if len(covered) >= min_sectors:
        return list(top_picks), 0

    included = {p["symbol"] for p in top_picks}
    result = list(top_picks)
    swapped = 0
    for candidate in full_pool:
        if len(covered) >= min_sectors:
            break
        if candidate["symbol"] in included:
            continue
        b = _bucket(candidate)
        if b == "Other" or b in covered:
            continue
        if len(result) >= n_pub:
            result.pop()  # drop weakest to keep total at n_pub
        if "macro_sector" not in candidate:
            raw = _pick_primary_sector(candidate["symbol"], memberships)
            candidate["primary_sector"] = raw
            candidate["macro_sector"] = _resolve_macro_sector(raw)
        result.append(candidate)
        included.add(candidate["symbol"])
        covered.add(b)
        swapped += 1
    return result[:n_pub], swapped


def _fetch_surveillance_lists() -> set:
    """Return set of NSE symbols under ASM/GSM (excluded from picks)."""
    syms: set[str] = set()
    for url in (NSE_ASM_LONG_URL, NSE_ASM_SHORT_URL, NSE_GSM_URL):
        try:
            r = requests.get(url, headers=NSE_HEADERS, timeout=15)
            if r.status_code != 200:
                continue
            df = pd.read_csv(io.StringIO(r.text))
            df.columns = df.columns.str.strip()
            col = next((c for c in ("Symbol", "SYMBOL", "Security Symbol") if c in df.columns), None)
            if col:
                syms.update(df[col].astype(str).str.strip().str.upper().tolist())
        except Exception as e:
            print(f"[surveillance] {url}: {e}")
    return syms


_VADER = None
_VADER_FAILED = False  # set once if vaderSentiment isn't installed; skip retrying

# Finance-flavored lexicon used as fallback when VADER is unavailable.
_POSITIVE_KEYWORDS = frozenset({
    "beat", "beats", "beaten", "surge", "surges", "rally", "rallies", "rallied",
    "gain", "gains", "gained", "rise", "rises", "rose", "jump", "jumps", "jumped",
    "soar", "soars", "soared", "high", "highs", "record", "milestone",
    "upgrade", "upgrades", "upgraded", "buy", "outperform", "overweight",
    "win", "wins", "won", "order", "orders", "deal", "deals", "contract",
    "profit", "profits", "growth", "expand", "expands", "expansion",
    "strong", "robust", "solid", "positive", "approval", "approved", "approves",
    "dividend", "bonus", "split", "acquisition", "acquires", "acquired",
    "double", "doubled", "tripled", "multibagger", "breakout",
})
_NEGATIVE_KEYWORDS = frozenset({
    "miss", "misses", "missed", "fall", "falls", "fell", "decline", "declines",
    "drop", "drops", "dropped", "plunge", "plunges", "plunged", "crash", "crashes",
    "tumble", "tumbles", "loss", "losses", "low", "lows", "weak", "weakness",
    "downgrade", "downgrades", "downgraded", "sell", "underperform", "underweight",
    "concern", "concerns", "warning", "warns", "cut", "cuts", "slash", "slashed",
    "fraud", "scam", "probe", "investigation", "lawsuit", "fine", "penalty",
    "downturn", "slowdown", "halt", "suspended", "resign", "resigns", "resigned",
    "default", "defaults", "delay", "delays", "delisting",
})


def _score_lexicon(text: str) -> float:
    """Crude keyword-count sentiment fallback. Returns compound-style score on [-1, 1]."""
    if not text:
        return 0.0
    tokens = set(text.lower().replace(",", " ").replace(".", " ").split())
    pos = len(tokens & _POSITIVE_KEYWORDS)
    neg = len(tokens & _NEGATIVE_KEYWORDS)
    if pos + neg == 0:
        return 0.0
    return (pos - neg) / (pos + neg)


def _get_vader():
    """Lazy init: VADER analyzer loaded on first use (avoids ~100ms cold-start hit)."""
    global _VADER, _VADER_FAILED
    if _VADER_FAILED:
        return None
    if _VADER is None:
        try:
            from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
            _VADER = SentimentIntensityAnalyzer()
        except Exception as e:
            _VADER_FAILED = True
            print(f"[vader] not available — falling back to lexicon. Reason: {e}")
            return None
    return _VADER


def _score_sentiment(text: str) -> float | None:
    """Try VADER, fall back to keyword lexicon. Returns None only on empty text."""
    if not text:
        return None
    v = _get_vader()
    if v is not None:
        try:
            return float(v.polarity_scores(text)["compound"])
        except Exception as e:
            print(f"[vader] scoring failed, using lexicon: {e}")
    return _score_lexicon(text)


# ── Gemini (LLM) ─────────────────────────────────────────────────────────────
# Smarter sentiment/relevance scoring than VADER, and one-line plain-English
# explanations for picks that fell. Both paths fail gracefully — caller falls
# back to VADER/heuristic logic if the key is missing or the API errors.

_GEMINI_CLIENT = None
_GEMINI_FAILED = False

# Rate limiting: free-tier Gemini returns 503/429 under load. After every
# GEMINI_BATCH_SIZE calls we pause for GEMINI_COOLDOWN_S seconds.
GEMINI_BATCH_SIZE = 5
GEMINI_COOLDOWN_S = 10.0
_GEMINI_CALL_TIMES: list[float] = []

# Today-only cache: free tier is 20 requests/day. We cache every successful
# Gemini call by input hash in Firestore (collection `gemini_cache`, one doc
# per day). Locally the on-disk Firestore shim persists this to JSON, so
# repeated runs in the same day reuse prior results.
GEMINI_CACHE_COLL = "gemini_cache"
_GEMINI_CACHE_TODAY: dict | None = None  # in-memory copy of today's doc


def _gemini_cache_key(fn: str, payload: str) -> str:
    """Stable 16-char key from (function, model, prompt-or-payload)."""
    import hashlib as _hl
    h = _hl.sha256(f"{fn}|{GEMINI_MODEL}|{payload}".encode("utf-8")).hexdigest()
    return h[:16]


def _gemini_cache_load() -> dict:
    """Load today's cache doc once per process; subsequent calls hit memory."""
    global _GEMINI_CACHE_TODAY
    if _GEMINI_CACHE_TODAY is not None:
        return _GEMINI_CACHE_TODAY
    today = datetime.now(IST).strftime("%Y-%m-%d")
    try:
        doc = db.collection(GEMINI_CACHE_COLL).document(today).get()
        _GEMINI_CACHE_TODAY = doc.to_dict() if doc.exists else {}
    except Exception as e:
        print(f"[gemini-cache] load failed: {e}")
        _GEMINI_CACHE_TODAY = {}
    return _GEMINI_CACHE_TODAY


def _gemini_cache_get(key: str):
    entry = _gemini_cache_load().get(key)
    if isinstance(entry, dict):
        return entry.get("value")
    return None


def _gemini_cache_set(key: str, value) -> None:
    cache = _gemini_cache_load()
    cache[key] = {"value": value, "ts": datetime.now(IST).isoformat()}
    today = datetime.now(IST).strftime("%Y-%m-%d")
    try:
        db.collection(GEMINI_CACHE_COLL).document(today).set(cache, merge=True)
    except Exception as e:
        print(f"[gemini-cache] save failed: {e}")


def _gemini_throttle() -> None:
    """Sliding-window rate limiter — sleeps if the recent batch is full."""
    now = time.time()
    # Drop timestamps older than the cooldown window
    while _GEMINI_CALL_TIMES and now - _GEMINI_CALL_TIMES[0] > GEMINI_COOLDOWN_S:
        _GEMINI_CALL_TIMES.pop(0)
    if len(_GEMINI_CALL_TIMES) >= GEMINI_BATCH_SIZE:
        wait = GEMINI_COOLDOWN_S - (now - _GEMINI_CALL_TIMES[0])
        if wait > 0:
            print(f"[gemini] rate-limit: sleeping {wait:.1f}s after {GEMINI_BATCH_SIZE} calls")
            time.sleep(wait)
            _GEMINI_CALL_TIMES.clear()
    _GEMINI_CALL_TIMES.append(time.time())


def _gemini_generate(client, **kwargs):
    """Wraps client.models.generate_content with throttle + one retry on 503/429."""
    _gemini_throttle()
    try:
        return client.models.generate_content(**kwargs)
    except Exception as e:
        msg = str(e)
        if "503" in msg or "UNAVAILABLE" in msg or "429" in msg or "RESOURCE_EXHAUSTED" in msg:
            print(f"[gemini] transient error, retrying in {GEMINI_COOLDOWN_S:.0f}s: {msg[:120]}")
            time.sleep(GEMINI_COOLDOWN_S)
            _GEMINI_CALL_TIMES.clear()
            _gemini_throttle()
            return client.models.generate_content(**kwargs)
        raise


def _get_gemini():
    """Lazy-init google-genai client. Returns None if key missing or import fails."""
    global _GEMINI_CLIENT, _GEMINI_FAILED
    if _GEMINI_FAILED:
        return None
    if not GEMINI_API_KEY:
        return None
    if _GEMINI_CLIENT is None:
        try:
            from google import genai
            _GEMINI_CLIENT = genai.Client(api_key=GEMINI_API_KEY)
        except Exception as e:
            _GEMINI_FAILED = True
            print(f"[gemini] init failed — falling back to VADER/heuristics. Reason: {e}")
            return None
    return _GEMINI_CLIENT


def _gemini_score_headlines(items: list[dict]) -> list[dict] | None:
    """One batched call: score (symbol, headline) pairs for sentiment + relevance.
    Input:  [{"symbol": "INFY", "headline": "..."}, ...]
    Output: [{"sentiment": -0.42, "relevant": true, "catalyst": "regulatory"}, ...]
            Same length & order as input. Returns None on any failure so the
            caller can fall back to VADER/lexicon.
    """
    if not items:
        return []
    client = _get_gemini()
    if client is None:
        return None
    import json as _json

    def _score_chunk(chunk: list[dict]) -> list[dict] | None:
        numbered = "\n".join(
            f"{i+1}. {it['symbol']}: {it['headline']}" for i, it in enumerate(chunk)
        )
        # Cache key uses only the (symbol, headline) pairs — same input → same
        # output, and stable within the day.
        cache_payload = "\n".join(f"{it['symbol']}::{it['headline']}" for it in chunk)
        cache_key = _gemini_cache_key("score_headlines", cache_payload)
        cached = _gemini_cache_get(cache_key)
        if cached is not None:
            print(f"[gemini-cache] hit score_headlines ({len(chunk)} items)")
            return cached
        prompt = (
            "You are a financial analyst rating Indian NSE stock-market news headlines.\n"
            "For EACH numbered headline below, return one JSON object with fields:\n"
            "  sentiment: float in [-1, 1] (-1=very bearish, +1=very bullish, 0=neutral)\n"
            "  relevant:  true if the headline is specifically about the named company;\n"
            "             false if it's a market roundup, sector note, or unrelated\n"
            "  catalyst:  one of [earnings, order_win, regulatory, downgrade, upgrade,\n"
            "             M&A, litigation, macro, sector, technical, other]\n\n"
            "Return ONLY a JSON array with one object per input headline, in the same order.\n"
            "No prose, no markdown fences.\n\n"
            f"{numbered}"
        )
        try:
            resp = _gemini_generate(
                client,
                model=GEMINI_MODEL,
                contents=prompt,
                config={"response_mime_type": "application/json"},
            )
            text = (resp.text or "").strip()
            data = _json.loads(text)
            if not isinstance(data, list) or len(data) != len(chunk):
                print(f"[gemini] chunk shape mismatch: got {len(data) if isinstance(data, list) else type(data).__name__}, expected {len(chunk)}")
                return None
            _gemini_cache_set(cache_key, data)
            return data
        except Exception as e:
            print(f"[gemini] chunk scoring failed: {e}")
            return None

    # Chunk into groups of GEMINI_BATCH_SIZE so each request stays small and
    # the throttle has a chance to pace us under the rate limit.
    out: list[dict] = []
    for start in range(0, len(items), GEMINI_BATCH_SIZE):
        chunk = items[start:start + GEMINI_BATCH_SIZE]
        chunk_result = _score_chunk(chunk)
        if chunk_result is None:
            # Per-chunk failure: leave VADER scores in place for THIS chunk,
            # but keep going so other chunks can still benefit from Gemini.
            out.extend([{"sentiment": None, "relevant": True, "catalyst": "other"}] * len(chunk))
            continue
        for d in chunk_result:
            s = d.get("sentiment")
            try:
                s_f = float(s) if s is not None else None
            except (TypeError, ValueError):
                s_f = None
            if s_f is not None:
                s_f = max(-1.0, min(1.0, s_f))
            out.append({
                "sentiment": s_f,
                "relevant": bool(d.get("relevant", True)),
                "catalyst": str(d.get("catalyst") or "other"),
            })
    return out if len(out) == len(items) else None


def _gemini_explain_drop(ctx: dict) -> str | None:
    """Generate a one-line plain-English reason a stock fell.
    `ctx` keys: symbol, ret_pct (negative number), sector, sector_ret_pct,
    nifty_ret_pct, broke_levels (list[str]), headlines (list[str]), status.
    Returns None on failure so caller can fall back to heuristic cascade."""
    client = _get_gemini()
    if client is None:
        return None
    parts = [
        f"Stock {ctx['symbol']} is down {abs(ctx['ret_pct']):.2f}% since entry.",
        f"Status: {ctx.get('status', 'OPEN')}.",
    ]
    sec = ctx.get("sector")
    if sec and ctx.get("sector_ret_pct") is not None:
        parts.append(f"Sector ({sec}) move since entry: {ctx['sector_ret_pct']:+.2f}%.")
    elif sec:
        parts.append(f"Sector: {sec}.")
    if ctx.get("nifty_ret_pct") is not None:
        parts.append(f"NIFTY 50 move since entry: {ctx['nifty_ret_pct']:+.2f}%.")
    if ctx.get("broke_levels"):
        parts.append(f"Broke technical levels: {', '.join(ctx['broke_levels'])}.")
    if ctx.get("headlines"):
        parts.append("Recent headlines: " + " | ".join(h for h in ctx["headlines"][:3] if h))
    parts.append(
        "\nIn ONE concise sentence (max 22 words), explain the most likely reason "
        "for the drop. Lead with stock-specific news if any; otherwise call out "
        "sector or market weakness. No filler, no quotes, no markdown."
    )
    prompt = " ".join(parts)
    # Cache key: symbol + rounded return + broke levels (drop-reason should be
    # stable within the day even if intra-day price ticks).
    cache_payload = (
        f"{ctx['symbol']}|{round(ctx['ret_pct'], 1)}|"
        f"{','.join(ctx.get('broke_levels') or [])}|{ctx.get('status', '')}"
    )
    cache_key = _gemini_cache_key("explain_drop", cache_payload)
    cached = _gemini_cache_get(cache_key)
    if cached is not None:
        print(f"[gemini-cache] hit explain_drop {ctx['symbol']}")
        return cached
    try:
        resp = _gemini_generate(client, model=GEMINI_MODEL, contents=prompt)
        text = (resp.text or "").strip().strip('"').strip("'")
        text = " ".join(text.split())
        result = text or None
        if result:
            _gemini_cache_set(cache_key, result)
        return result
    except Exception as e:
        print(f"[gemini] reason gen failed for {ctx.get('symbol')}: {e}")
        return None


def _gemini_morning_synthesis(proxies: list[dict], picks: list[dict],
                              regime: dict | None) -> dict | None:
    """Generate both the overnight narrative and the open-bell action plan in
    ONE API call. Returns {'overnight': str, 'action_plan': str} or None on
    failure (caller should hide the section, not block the brief)."""
    client = _get_gemini()
    if client is None:
        return None
    if not proxies and not picks:
        return None
    import json as _json

    proxy_lines = "; ".join(
        f"{p['label']} {p['change_pct']:+.2f}%" for p in proxies
    ) or "n/a"
    adr_lines = "; ".join(
        f"{p['symbol']} ADR {p.get('adr_change_pct'):+.2f}%"
        for p in picks if p.get("adr_change_pct") is not None
    ) or "no ADR moves"
    # Top movers among yesterday's picks (using current_pct vs entry if computed
    # elsewhere; otherwise just symbols and setup).
    pick_summary = ", ".join(f"{p['symbol']} ({p.get('setup', '?')})" for p in picks[:10])

    regime_line = ""
    if regime:
        regime_line = (
            f"Yesterday's macro regime: {regime.get('status', '?')} "
            f"(score {regime.get('score', '?')}/100, "
            f"NIFTY {regime.get('nifty_close', '?')}, VIX {regime.get('vix', '?')})."
        )

    prompt = (
        "You are a market-open briefing writer for an Indian NSE swing-trading desk. "
        "It is now ~8:30 AM IST, ~45 minutes before NSE opens at 9:15. "
        "NSE was closed overnight; the data below shows what happened in global "
        "markets while we slept and yesterday's picks that we'll re-evaluate at open.\n\n"
        f"Overnight global proxies: {proxy_lines}\n"
        f"ADR moves on our picks: {adr_lines}\n"
        f"Yesterday's picks: {pick_summary}\n"
        f"{regime_line}\n\n"
        "Return a JSON object with EXACTLY these two keys (no other keys, no prose):\n"
        "  overnight: 2-3 short sentences interpreting what overnight markets are "
        "saying about Indian market direction at open. Reference specific moves "
        "(e.g. \"Dow Fut down 0.6% on tariff news\"). Don't just restate the data.\n"
        "  action_plan: 3-4 short sentences telling a trader what to watch in the "
        "opening 30 minutes. Be specific: which picks are at risk, which look "
        "ready to gap up, what the broader market signal is. No filler."
    )

    cache_payload = f"{proxy_lines}|{adr_lines}|{pick_summary}|{regime_line}"
    cache_key = _gemini_cache_key("morning_synthesis", cache_payload)
    cached = _gemini_cache_get(cache_key)
    if cached is not None:
        print("[gemini-cache] hit morning_synthesis")
        return cached
    try:
        resp = _gemini_generate(
            client,
            model=GEMINI_MODEL,
            contents=prompt,
            config={"response_mime_type": "application/json"},
        )
        text = (resp.text or "").strip()
        data = _json.loads(text)
        if not isinstance(data, dict):
            return None
        out = {
            "overnight": str(data.get("overnight", "")).strip(),
            "action_plan": str(data.get("action_plan", "")).strip(),
        }
        if out["overnight"] or out["action_plan"]:
            _gemini_cache_set(cache_key, out)
            return out
        return None
    except Exception as e:
        print(f"[gemini] morning synthesis failed: {e}")
        return None


def _morning_synthesis_html(synth: dict | None) -> str:
    """Render the LLM-generated overnight narrative + action plan. Empty on None."""
    if not synth:
        return ""
    blocks = []
    if synth.get("overnight"):
        blocks.append(
            "<div style='font-family:Arial,sans-serif;border-left:4px solid #1f4e79;"
            "background:#f4f8fc;padding:10px 14px;margin:8px 0;'>"
            "<div style='font-size:12px;font-weight:bold;color:#1f4e79;text-transform:uppercase;letter-spacing:0.5px;margin-bottom:4px;'>"
            "Overnight Read · AI</div>"
            f"<div style='font-size:14px;color:#222;line-height:1.5;'>{synth['overnight']}</div>"
            "</div>"
        )
    if synth.get("action_plan"):
        blocks.append(
            "<div style='font-family:Arial,sans-serif;border-left:4px solid #0a7d2c;"
            "background:#f1f8f3;padding:10px 14px;margin:8px 0 14px;'>"
            "<div style='font-size:12px;font-weight:bold;color:#0a7d2c;text-transform:uppercase;letter-spacing:0.5px;margin-bottom:4px;'>"
            "Open-bell Action Plan · AI</div>"
            f"<div style='font-size:14px;color:#222;line-height:1.5;'>{synth['action_plan']}</div>"
            "</div>"
        )
    return "".join(blocks)


# Macro-bucket → closest Nifty sector index (for sector-return context in
# the reason column). Buckets not listed fall back to "no sector context".
MACRO_TO_NIFTY_INDEX = {
    "Banking & Finance":                "Nifty Bank",
    "IT & Technology":                  "Nifty IT",
    "Energy & Commodities":             "Nifty Energy",
    "Consumer & Retail":                "Nifty FMCG",
    "Pharma & Healthcare":              "Nifty Pharma",
    "Auto & Ancillaries":               "Nifty Auto",
    "Infrastructure & Capital Goods":   "Nifty Infrastructure",
    "Real Estate":                      "Nifty Realty",
    "Media & Telecom":                  "Nifty Media",
}


def _fetch_news_google(symbols: list[str], max_per_symbol: int = 3) -> dict:
    """Google News RSS fallback for symbols Marketaux missed. Sentiment via VADER.
    Returns same shape as _fetch_news_marketaux. Articles tagged provider='google'."""
    if not symbols:
        return {}
    out: dict[str, list[dict]] = {}
    cutoff = datetime.now(IST) - timedelta(hours=NEWS_LOOKBACK_HOURS)
    for sym in symbols:
        q = quote_plus(f"{sym} NSE share")
        url = GOOGLE_NEWS_RSS.format(q=q)
        try:
            r = requests.get(url, timeout=8)
            r.raise_for_status()
            root = ET.fromstring(r.text)
        except Exception as e:
            print(f"[news-google] {sym}: {e}")
            continue

        articles: list[dict] = []
        for item in root.findall(".//item"):
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            pub = (item.findtext("pubDate") or "").strip()
            if not title or not link:
                continue

            # Lookback filter
            try:
                pub_dt = parsedate_to_datetime(pub) if pub else None
            except (TypeError, ValueError):
                pub_dt = None
            if pub_dt and pub_dt < cutoff:
                continue

            # Title format: "Headline - Source"
            if " - " in title:
                headline, source = title.rsplit(" - ", 1)
            else:
                headline, source = title, ""
            headline = headline.strip()

            # Drop generic market roundups
            hl_lower = headline.lower()
            if any(pat in hl_lower for pat in NEWS_TITLE_BLACKLIST):
                continue

            # Symbol relevance check — title must mention the symbol or its variants
            # (Google News occasionally returns adjacent articles)
            if sym.upper() not in headline.upper():
                continue

            domain = _domain_from_url(link)

            # Junk-domain filter
            if domain in NEWS_DOMAIN_BLACKLIST:
                print(f"[news-google] dropping junk domain {domain}: {headline[:60]!r}")
                continue

            sent = _score_sentiment(headline)
            articles.append({
                "headline": headline,
                "url": link,
                "source": source.strip(),
                "domain": domain,
                "weight": _source_weight(domain),
                "published": pub,
                "snippet": "",
                "sentiment": sent,
                "match_score": None,
                "provider": "google",
            })
            if len(articles) >= max_per_symbol:
                break

        if articles:
            out[sym] = articles

    # Batched Gemini rescoring: improves sentiment + drops mis-tagged articles.
    # On any failure we keep the VADER scores already on each article.
    pairs: list[tuple[str, int]] = []  # (symbol, index_in_symbol_articles)
    items: list[dict] = []
    for s, arts in out.items():
        for i, a in enumerate(arts):
            pairs.append((s, i))
            items.append({"symbol": s, "headline": a["headline"]})
    if items:
        scored = _gemini_score_headlines(items)
        if scored is not None and len(scored) == len(items):
            irrelevant_by_sym: dict[str, list[int]] = {}
            for (s, i), score in zip(pairs, scored):
                a = out[s][i]
                if score.get("sentiment") is not None:
                    a["sentiment"] = score["sentiment"]
                if score.get("catalyst"):
                    a["catalyst"] = score["catalyst"]
                if not score.get("relevant", True):
                    irrelevant_by_sym.setdefault(s, []).append(i)
            # Drop irrelevant articles (in reverse so indices stay valid)
            for s, idxs in irrelevant_by_sym.items():
                for i in sorted(idxs, reverse=True):
                    print(f"[gemini] dropping irrelevant for {s}: {out[s][i]['headline'][:60]!r}")
                    del out[s][i]
            # Remove symbols left with no articles
            out = {s: arts for s, arts in out.items() if arts}
            print(f"[gemini] rescored {len(items)} headlines, dropped {sum(len(v) for v in irrelevant_by_sym.values())} irrelevant")
    return out


def _domain_from_url(url: str) -> str:
    """Lowercase domain (without www.) from an article URL. Empty string on failure."""
    try:
        d = urlparse(url or "").netloc.lower()
        if d.startswith("www."):
            d = d[4:]
        return d
    except Exception:
        return ""


def _source_weight(domain: str) -> float:
    return SOURCE_WEIGHTS.get(domain, SOURCE_WEIGHT_DEFAULT)


def _fetch_news_marketaux(symbols: list[str]) -> dict:
    """Batch-fetch news + entity sentiment from Marketaux. Tries each exchange suffix
    in MARKETAUX_SUFFIXES, retrying only the symbols that returned no articles.
    Returns {SYMBOL: [{headline, url, source, domain, weight, published, snippet,
    sentiment, match_score}]} sorted by published_at desc. Silent fallback to {} on
    missing token / failure."""
    if not symbols:
        return {}
    if not MARKETAUX_API_TOKEN:
        print("[news] MARKETAUX_API_TOKEN not set; skipping news fetch")
        return {}

    out: dict[str, list[dict]] = {}

    published_after = (datetime.now(IST) - timedelta(hours=NEWS_LOOKBACK_HOURS)).strftime("%Y-%m-%dT%H:%M")

    def _query(syms: list[str], suffix: str) -> None:
        for i in range(0, len(syms), MARKETAUX_BATCH_SIZE):
            chunk = syms[i:i + MARKETAUX_BATCH_SIZE]
            syms_param = ",".join(f"{s}{suffix}" for s in chunk)
            params = {
                "countries": "in",
                "symbols": syms_param,
                "filter_entities": "true",
                "group_similar": "true",            # dedupe near-identical articles
                "sort": "entity_match_score",       # most-relevant first within the window
                "sort_order": "desc",
                "language": "en",
                "limit": MARKETAUX_ARTICLE_LIMIT,
                "published_after": published_after,
                "api_token": MARKETAUX_API_TOKEN,
            }
            if MARKETAUX_MIN_MATCH_SCORE > 0:
                params["min_match_score"] = MARKETAUX_MIN_MATCH_SCORE
                params["must_have_entities"] = "true"  # only meaningful when match_score floor is set
            if MARKETAUX_DOMAINS:
                params["domains"] = ",".join(MARKETAUX_DOMAINS)
            print(f"[news] querying {syms_param} (suffix={suffix}, params keys: {sorted(params.keys())})")
            try:
                r = requests.get(MARKETAUX_URL, params=params, timeout=10)
                r.raise_for_status()
                data = r.json()
            except Exception as e:
                print(f"[news] batch {chunk} ({suffix}): {e}")
                continue

            for article in data.get("data", []) or []:
                headline  = (article.get("title") or "").strip()
                url       = article.get("url") or ""
                source    = article.get("source") or ""
                published = article.get("published_at") or ""
                snippet   = (article.get("snippet") or article.get("description") or "").strip()
                domain    = _domain_from_url(url)
                weight    = _source_weight(domain)

                # Junk-domain filter
                if domain in NEWS_DOMAIN_BLACKLIST:
                    print(f"[news] dropping junk domain {domain}: {headline[:60]!r}")
                    continue

                # Drop generic market-roundup titles (these mention 10+ stocks, useless signal)
                hl_lower = headline.lower()
                if any(pat in hl_lower for pat in NEWS_TITLE_BLACKLIST):
                    print(f"[news] dropping roundup: {headline[:80]!r}")
                    continue

                for entity in article.get("entities", []) or []:
                    sym_raw = str(entity.get("symbol") or "").upper()
                    sym = sym_raw.split(".")[0].strip()
                    if not sym:
                        continue
                    sentiment = entity.get("sentiment_score")
                    match     = entity.get("match_score")

                    # Client-side match-score floor (filter low-relevance mentions)
                    if (match is not None and NEWS_LOCAL_MIN_MATCH_SCORE > 0
                            and float(match) < NEWS_LOCAL_MIN_MATCH_SCORE):
                        print(f"[news] dropping low-match ({float(match):.0f}<{NEWS_LOCAL_MIN_MATCH_SCORE}) "
                              f"for {sym}: {headline[:60]!r}")
                        continue

                    out.setdefault(sym, []).append({
                        "headline": headline,
                        "url": url,
                        "source": source,
                        "domain": domain,
                        "weight": weight,
                        "published": published,
                        "snippet": snippet,
                        "sentiment":   float(sentiment) if sentiment is not None else None,
                        "match_score": float(match)     if match     is not None else None,
                        "provider": "marketaux",
                    })

    remaining = list(symbols)
    for suffix in MARKETAUX_SUFFIXES:
        if not remaining:
            break
        _query(remaining, suffix)
        remaining = [s for s in symbols if s not in out]
        if remaining:
            print(f"[news] {len(remaining)}/{len(symbols)} symbols still no news after {suffix}; "
                  f"will retry with next suffix if available")

    for sym in out:
        out[sym].sort(key=lambda a: a.get("published", ""), reverse=True)
    return out


# ── Sentiment history (for momentum / delta ranking) ─────────────────────────

def _load_sentiment_history(symbols: list[str], days: int = SENTIMENT_HISTORY_DAYS) -> dict[str, list[float]]:
    """Return {SYMBOL: [prior_avg_sentiment, ...]} from the last `days` calendar days."""
    today = datetime.now(IST).date()
    out: dict[str, list[float]] = {s: [] for s in symbols}
    for d_offset in range(1, days + 1):
        d_str = (today - timedelta(days=d_offset)).strftime("%Y-%m-%d")
        try:
            doc = db.collection(SENTIMENT_HISTORY_COLL).document(d_str).get()
            if not doc.exists:
                continue
            data = doc.to_dict() or {}
            for sym in symbols:
                entry = data.get(sym)
                if isinstance(entry, dict) and entry.get("avg_sentiment") is not None:
                    out[sym].append(float(entry["avg_sentiment"]))
        except Exception as e:
            print(f"[sentiment-history] {d_str}: {e}")
    return out


def _persist_sentiment(symbol_to_avg: dict[str, dict]) -> None:
    """Store today's per-symbol avg sentiment in Firestore for future delta computation."""
    if not symbol_to_avg:
        return
    today = datetime.now(IST).strftime("%Y-%m-%d")
    try:
        db.collection(SENTIMENT_HISTORY_COLL).document(today).set(symbol_to_avg, merge=True)
    except Exception as e:
        print(f"[sentiment-history] persist failed: {e}")


# ── History cache (Firestore) ─────────────────────────────────────────────────

HISTORY_COLL = "bhavcopy"


def _load_existing_dates() -> set[str]:
    """Return set of YYYY-MM-DD strings already stored."""
    docs = db.collection(HISTORY_COLL).select([]).stream()
    return {d.id for d in docs}


def _store_day(d: date, stocks: dict, indices: dict | None) -> None:
    payload = {
        "date": d.strftime("%Y-%m-%d"),
        "stocks": stocks,
        "nifty":   (indices or {}).get("nifty"),
        "vix":     (indices or {}).get("vix"),
        "sectors": (indices or {}).get("sectors", {}),
    }
    db.collection(HISTORY_COLL).document(d.strftime("%Y-%m-%d")).set(payload)


def _candidate_trading_days(target: int) -> list[date]:
    """Mon-Fri going backwards from today. Holidays handled by 404-on-fetch."""
    today = datetime.now(IST).date()
    out = []
    d = today
    # Walk back enough calendar days to cover `target` weekdays.
    while len(out) < int(target * 1.5) + 30:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
        if d < today - timedelta(days=600):
            break
    return out


def ensure_history(target_days: int = TARGET_HISTORY_DAYS) -> dict:
    """Backfill missing trading days into Firestore. Returns telemetry."""
    existing = _load_existing_dates()
    candidates = _candidate_trading_days(target_days)
    missing = [d for d in candidates if d.strftime("%Y-%m-%d") not in existing]

    if not missing:
        return {"existing": len(existing), "fetched": 0, "skipped_404": 0, "errors": 0}

    print(f"[history] existing={len(existing)} missing={len(missing)}")
    started = time.time()
    fetched = skipped = errors = 0

    def _do(d: date):
        stocks = _fetch_bhavcopy(d)
        indices = _fetch_indices(d) if stocks else None
        return d, stocks, indices

    with ThreadPoolExecutor(max_workers=MAX_FETCH_WORKERS) as ex:
        futures = {ex.submit(_do, d): d for d in missing}
        for fut in as_completed(futures):
            if time.time() - started > FETCH_TIME_BUDGET_S:
                print("[history] time budget exceeded; remaining days deferred to next run")
                for f in futures:
                    f.cancel()
                break
            try:
                d, stocks, indices = fut.result()
                if stocks is None:
                    skipped += 1  # likely a holiday
                    continue
                _store_day(d, stocks, indices)
                fetched += 1
            except Exception as e:
                print(f"[history] {futures[fut]}: {e}")
                errors += 1

    return {
        "existing": len(existing),
        "fetched": fetched,
        "skipped_404": skipped,
        "errors": errors,
    }


def _series_from_map(m: dict) -> pd.Series:
    if not m:
        return pd.Series(dtype=float)
    idx = sorted(m.keys())
    return pd.Series([m[d] for d in idx], index=pd.DatetimeIndex(idx))


def load_history(universe: list[str]) -> tuple[dict[str, pd.Series], dict[str, pd.Series], dict]:
    """
    Returns:
      closes: {symbol: pd.Series of close prices indexed by date}
      turns:  {symbol: pd.Series of daily turnover (₹) indexed by date}
      macro:  {
        'nifty':   pd.Series,
        'vix':     pd.Series,
        'sectors': {sector_name: pd.Series},
        'fii':     pd.Series of daily FII net (₹ Cr),
        'dii':     pd.Series of daily DII net (₹ Cr),
      }
    """
    docs = db.collection(HISTORY_COLL).order_by("date").stream()
    universe_set = set(universe)

    by_symbol_close: dict[str, dict[date, float]] = {s: {} for s in universe_set}
    by_symbol_turn:  dict[str, dict[date, float]] = {s: {} for s in universe_set}
    nifty_map:   dict[date, float] = {}
    vix_map:     dict[date, float] = {}
    sectors_map: dict[str, dict[date, float]] = {}
    fii_map:     dict[date, float] = {}
    dii_map:     dict[date, float] = {}

    for doc in docs:
        data = doc.to_dict()
        d = pd.Timestamp(data["date"]).date()
        if data.get("nifty") is not None:
            nifty_map[d] = float(data["nifty"])
        if data.get("vix") is not None:
            vix_map[d] = float(data["vix"])
        for sname, sval in (data.get("sectors") or {}).items():
            try:
                sectors_map.setdefault(sname, {})[d] = float(sval)
            except (TypeError, ValueError):
                pass    
        if data.get("fii_net_cr") is not None:
            fii_map[d] = float(data["fii_net_cr"])
        if data.get("dii_net_cr") is not None:
            dii_map[d] = float(data["dii_net_cr"])
        for sym, ohlcv in data.get("stocks", {}).items():
            if sym not in universe_set:
                continue
            by_symbol_close[sym][d] = ohlcv["c"]
            by_symbol_turn[sym][d]  = ohlcv["t"]

    closes, turns = {}, {}
    for sym in universe_set:
        if not by_symbol_close[sym]:
            continue
        idx = sorted(by_symbol_close[sym].keys())
        dt_idx = pd.DatetimeIndex(idx)
        closes[sym] = pd.Series([by_symbol_close[sym][d] for d in idx], index=dt_idx)
        turns[sym]  = pd.Series([by_symbol_turn[sym][d]  for d in idx], index=dt_idx)

    macro = {
        "nifty":   _series_from_map(nifty_map),
        "vix":     _series_from_map(vix_map),
        "sectors": {n: _series_from_map(m) for n, m in sectors_map.items()},
        "fii":     _series_from_map(fii_map),
        "dii":     _series_from_map(dii_map),
    }
    return closes, turns, macro


# ── Strategy ──────────────────────────────────────────────────────────────────

def compute_breadth(closes: dict[str, pd.Series]) -> dict:
    """Share of universe above 20DMA and 50DMA + advance/decline of latest session."""
    above_20 = above_50 = above_total_50 = 0
    advances = declines = 0
    for series in closes.values():
        if len(series) < 51:
            continue
        last = float(series.iloc[-1])
        prev = float(series.iloc[-2])
        dma20 = float(series.rolling(20).mean().iloc[-1])
        dma50 = float(series.rolling(50).mean().iloc[-1])
        above_total_50 += 1
        if last > dma20:
            above_20 += 1
        if last > dma50:
            above_50 += 1
        if last > prev:
            advances += 1
        elif last < prev:
            declines += 1
    if above_total_50 == 0:
        return {"pct_above_20": None, "pct_above_50": None,
                "advances": advances, "declines": declines, "ad_ratio": None}
    return {
        "pct_above_20": above_20 / above_total_50,
        "pct_above_50": above_50 / above_total_50,
        "advances": advances,
        "declines": declines,
        "ad_ratio": (advances / declines) if declines else float("inf"),
    }


def compute_sector_ranking(sectors: dict[str, pd.Series]) -> list[dict]:
    """Rank sector indices by 21-day return. Also includes 5-day for fresh rotation."""
    out = []
    for name, series in sectors.items():
        if len(series) < 22:
            continue
        last = float(series.iloc[-1])
        ret_5d  = last / float(series.iloc[-6])  - 1
        ret_21d = last / float(series.iloc[-22]) - 1
        out.append({
            "name": name.replace("Nifty ", "").replace("Index", "").strip(),
            "ret_5d_pct":  round(ret_5d * 100, 2),
            "ret_21d_pct": round(ret_21d * 100, 2),
        })
    out.sort(key=lambda x: x["ret_21d_pct"], reverse=True)
    return out


def compute_macro_regime(macro: dict, closes: dict[str, pd.Series]) -> dict:
    """Composite 0-100 macro/sentiment score with itemized contributions."""
    nifty: pd.Series = macro["nifty"]
    vix:   pd.Series = macro["vix"]
    fii:   pd.Series = macro["fii"]
    dii:   pd.Series = macro["dii"]

    score = 50  # neutral baseline
    breakdown: list[dict] = []

    def _add(label: str, points: int, value: str = ""):
        nonlocal score
        score += points
        breakdown.append({"label": label, "points": points, "value": value})

    # NIFTY trend vs 200DMA  ±20
    if len(nifty) >= 200:
        n_close = float(nifty.iloc[-1])
        n_200 = float(nifty.rolling(200).mean().iloc[-1])
        _add("NIFTY vs 200DMA",
             +20 if n_close > n_200 else -20,
             f"{n_close:.0f} {'>' if n_close > n_200 else '<'} {n_200:.0f}")

    # NIFTY trend vs 50DMA + slope  ±10
    if len(nifty) >= 55:
        n_close = float(nifty.iloc[-1])
        dma50 = nifty.rolling(50).mean()
        d50_now, d50_prev = float(dma50.iloc[-1]), float(dma50.iloc[-6])
        if n_close > d50_now and d50_now > d50_prev:
            _add("NIFTY > 50DMA & rising", +10, f"{n_close:.0f} > {d50_now:.0f}")
        elif n_close < d50_now:
            _add("NIFTY < 50DMA", -10, f"{n_close:.0f} < {d50_now:.0f}")
        else:
            _add("NIFTY flat trend", 0, f"{n_close:.0f} ≈ {d50_now:.0f}")

    # Breadth  ±15
    breadth = compute_breadth(closes)
    if breadth["pct_above_50"] is not None:
        pct = breadth["pct_above_50"]
        if pct >= BREADTH_STRONG:
            _add("Breadth (% > 50DMA)", +15, f"{pct:.0%}")
        elif pct <= BREADTH_WEAK:
            _add("Breadth (% > 50DMA)", -15, f"{pct:.0%}")
        else:
            _add("Breadth (% > 50DMA)", 0, f"{pct:.0%}")

    # India VIX  ±10
    if len(vix) > 0:
        vix_now = float(vix.iloc[-1])
        if vix_now < VIX_LOW:
            _add("India VIX (low)", +10, f"{vix_now:.1f}")
        elif vix_now > VIX_HIGH:
            _add("India VIX (elevated)", -10, f"{vix_now:.1f}")
        else:
            _add("India VIX", 0, f"{vix_now:.1f}")

    # FII 5-day cumulative  ±10
    if len(fii) >= 5:
        fii_5d = float(fii.iloc[-5:].sum())
        if fii_5d >= FII_5D_BULL_CR:
            _add("FII 5d flow", +10, f"₹{fii_5d:+,.0f} Cr")
        elif fii_5d <= FII_5D_BEAR_CR:
            _add("FII 5d flow", -10, f"₹{fii_5d:+,.0f} Cr")
        else:
            _add("FII 5d flow", 0, f"₹{fii_5d:+,.0f} Cr")
    elif len(fii) > 0:
        _add("FII flow (partial history)", 0, f"₹{float(fii.iloc[-1]):+,.0f} Cr (1d)")
    else:
        _add("FII flow", 0, "unavailable")

    # DII 5-day cumulative (cushion signal, ±5)
    if len(dii) >= 5:
        dii_5d = float(dii.iloc[-5:].sum())
        if dii_5d > 0:
            _add("DII 5d flow", +5, f"₹{dii_5d:+,.0f} Cr")
        else:
            _add("DII 5d flow", -5, f"₹{dii_5d:+,.0f} Cr")

    score = max(0, min(100, score))
    if score >= 70:
        status, color = "RISK-ON", "#070"
    elif score >= 40:
        status, color = "NEUTRAL", "#a35f00"
    else:
        status, color = "RISK-OFF", "#b00"

    return {
        "score": score,
        "status": status,
        "color": color,
        "breakdown": breakdown,
        "vix": float(vix.iloc[-1]) if len(vix) else None,
        "breadth": breadth,
        "nifty_close": float(nifty.iloc[-1]) if len(nifty) else None,
        "fii_5d": float(fii.iloc[-5:].sum()) if len(fii) >= 5 else None,
        "dii_5d": float(dii.iloc[-5:].sum()) if len(dii) >= 5 else None,
        "fii_today": float(fii.iloc[-1]) if len(fii) else None,
        "dii_today": float(dii.iloc[-1]) if len(dii) else None,
    }


def adjust_top_n(score: int) -> int:
    """Always publish full TOP_N. Macro card still flags RISK-OFF up top — user sizes positions."""
    return TOP_N


def _classify_setup(close: pd.Series, ema9: pd.Series, ema20: pd.Series,
                    last_close: float, ema9_now: float) -> str:
    """Tag setup: FRESH-CROSS > BREAKOUT > PULLBACK > TREND."""
    # Fresh 9/20 cross within last 3 sessions
    diff = ema9 - ema20
    if diff.iloc[-1] > 0 and diff.iloc[-4] <= 0:
        return "FRESH-CROSS"

    # Squeeze breakout: prior 10-day EMA spread tight, today breaks 10-day high
    spread_pct = (ema9 - ema20).abs() / close
    prior_high = float(close.iloc[-11:-1].max())
    if spread_pct.iloc[-11:-1].max() < 0.015 and last_close > prior_high:
        return "BREAKOUT"

    # Pullback: close dipped to 9EMA in last 3 sessions and bounced back above it
    if float(close.iloc[-3:].min()) <= float(ema9.iloc[-3:].max()) * 1.01 \
            and last_close > ema9_now:
        return "PULLBACK"

    return "TREND"


def _score_one(sym: str, close: pd.Series, turn: pd.Series, funnel: dict) -> dict | None:
    if len(close) < MIN_HISTORY:
        return None
    funnel["history"] += 1

    last_close = float(close.iloc[-1])
    prev_close = float(close.iloc[-2]) if len(close) >= 2 else last_close
    dod_ret = (last_close / prev_close - 1) if prev_close > 0 else 0.0
    ema9  = close.ewm(span=9,  adjust=False).mean()
    ema20 = close.ewm(span=20, adjust=False).mean()
    dma50 = close.rolling(50).mean()
    ema9_now, ema20_now, dma50_now = float(ema9.iloc[-1]), float(ema20.iloc[-1]), float(dma50.iloc[-1])

    # Momentum gate: short-term stack + 20EMA rising + not structurally broken
    if not (last_close > ema9_now > ema20_now):
        return None
    if ema20_now <= float(ema20.iloc[-6]):
        return None
    if last_close < dma50_now * 0.95:
        return None
    funnel["trend"] += 1

    avg_turnover = float(turn.iloc[-TURNOVER_WINDOW:].mean())
    if avg_turnover < MIN_TURNOVER_INR:
        return None
    funnel["liquid"] += 1

    # ATR (close-to-close proxy; switch to true range once h/l have backfilled)
    atr = float(close.diff().abs().rolling(ATR_WINDOW).mean().iloc[-1])
    if not (atr > 0):
        return None

    # Ranking: 21-day return minus penalty when price is extended above 20EMA
    if len(close) < MOMENTUM_DAYS + 1:
        return None
    ret_21 = last_close / float(close.iloc[-1 - MOMENTUM_DAYS]) - 1
    ema20_dist = (last_close - ema20_now) / ema20_now
    raw_score = ret_21 - EXTENSION_PENALTY * max(0.0, ema20_dist - EXTENSION_THRESHOLD)

    setup = _classify_setup(close, ema9, ema20, last_close, ema9_now)

    # Stops/targets — ATR-based, sized for 1W–1M swing
    sl_atr  = last_close - ATR_SL_MULT * atr
    sl      = max(ema20_now * 0.99, sl_atr)  # tighter of (just under 20EMA) vs (1.5 ATR)
    t_week  = last_close + ATR_TGT_WEEK_MULT  * atr
    t_month = last_close + ATR_TGT_MONTH_MULT * atr
    risk    = last_close - sl

    lookback = min(252, len(close))
    high_52w = float(close.iloc[-lookback:].max())

    return {
        "symbol": sym,
        "setup": setup,
        "raw_score": raw_score,
        "dod_pct": round(dod_ret * 100, 2),
        "ret_21d_pct": round(ret_21 * 100, 2),
        "extension_pct": round(ema20_dist * 100, 1),
        "atr": round(atr, 2),
        "atr_pct": round(atr / last_close * 100, 2),
        "entry": round(last_close, 2),
        "entry_close": round(last_close, 2),
        "stop_loss": round(sl, 2),
        "sl_pct": round((sl / last_close - 1) * 100, 1),
        "target_week": round(t_week, 2),
        "target_week_pct": round((t_week / last_close - 1) * 100, 1),
        "target_month": round(t_month, 2),
        "target_month_pct": round((t_month / last_close - 1) * 100, 1),
        "rr_month": round((t_month - last_close) / risk, 2) if risk > 0 else 0.0,
        "ema9": round(ema9_now, 2),
        "ema20": round(ema20_now, 2),
        "dma50": round(dma50_now, 2),
        "high_52w": round(high_52w, 2),
        "pct_below_high": round((1 - last_close / high_52w) * 100, 1),
        "turnover_cr": round(avg_turnover / 1e7, 2),
    }


def _persist_fii_dii_today(fd: dict) -> None:
    """Merge today's FII/DII numbers onto today's bhavcopy doc."""
    today = datetime.now(IST).strftime("%Y-%m-%d")
    db.collection(HISTORY_COLL).document(today).set(
        {"fii_net_cr": fd.get("fii_net_cr"), "dii_net_cr": fd.get("dii_net_cr")},
        merge=True,
    )


def run_scan() -> dict:
    universe = load_universe()
    print(f"[scan] universe size: {len(universe)}")

    backfill = ensure_history()
    print(f"[scan] backfill telemetry: {backfill}")

    # Best-effort FII/DII fetch for today; merge into Firestore before load_history
    fii_dii_today = _fetch_fii_dii()
    if fii_dii_today:
        try:
            _persist_fii_dii_today(fii_dii_today)
            print(f"[scan] FII/DII persisted: {fii_dii_today}")
        except Exception as e:
            print(f"[scan] FII/DII persist failed: {e}")
    else:
        print("[scan] FII/DII unavailable this run")

    closes, turns, macro = load_history(universe)
    print(f"[scan] loaded {len(closes)} symbols, NIFTY days={len(macro['nifty'])}, "
          f"VIX days={len(macro['vix'])}, sectors={len(macro['sectors'])}, "
          f"FII days={len(macro['fii'])}")

    funnel = {"universe": len(universe), "frames": len(closes),
              "history": 0, "trend": 0, "liquid": 0}
    candidates: list[dict] = []

    for sym, close in closes.items():
        try:
            scored = _score_one(sym, close, turns[sym], funnel)
            if scored:
                candidates.append(scored)
        except Exception as e:
            print(f"[skip] {sym}: {e}")

    if candidates:
        scores = pd.Series([c["raw_score"] for c in candidates])
        mean, std = float(scores.mean()), float(scores.std())
        for c in candidates:
            c["z"] = round((c["raw_score"] - mean) / std, 2) if std > 0 else 0.0
            # raw_score retained for later sentiment adjustment
        candidates.sort(key=lambda x: x["z"], reverse=True)

    # Event filters — applied AFTER ranking so funnel telemetry shows the impact
    surveillance = _fetch_surveillance_lists()
    earnings = _fetch_earnings_calendar()
    print(f"[scan] surveillance list size: {len(surveillance)}; "
          f"upcoming results: {len(earnings)}")
    funnel["surveillance_excluded"] = 0
    funnel["earnings_excluded"] = 0
    funnel["negative_sentiment_excluded"] = 0
    today_d = datetime.now(IST).date()
    filtered: list[dict] = []
    for c in candidates:
        sym = c["symbol"]
        if sym in surveillance:
            funnel["surveillance_excluded"] += 1
            continue
        e_date = earnings.get(sym)
        if e_date is not None:
            days_to = (e_date - today_d).days
            c["earnings_in_days"] = days_to
            c["earnings_date"] = e_date.strftime("%d-%b")
            if 0 <= days_to <= EARNINGS_EXCLUSION_DAYS:
                funnel["earnings_excluded"] += 1
                continue
        filtered.append(c)

    # Sentiment-aware re-ranking on the top filtered candidates.
    # Fetch is bounded to SENTIMENT_FETCH_DEPTH so we stay inside the API budget.
    sentiment_pool_in = filtered[:SENTIMENT_FETCH_DEPTH]
    pool_symbols = [c["symbol"] for c in sentiment_pool_in]
    news_map = _fetch_news_marketaux(pool_symbols) if sentiment_pool_in else {}

    # Google News RSS fallback for symbols Marketaux returned nothing for
    missing = [s for s in pool_symbols if s not in news_map]
    if missing:
        print(f"[news] {len(missing)} symbols missed by Marketaux, trying Google News: {missing}")
        google_map = _fetch_news_google(missing)
        for sym, articles in google_map.items():
            news_map[sym] = articles
        print(f"[news] Google filled {len(google_map)}/{len(missing)} symbols")

    # Pre-load 3-day prior sentiment for momentum/delta ranking
    history_map = _load_sentiment_history(pool_symbols) if sentiment_pool_in else {}

    sentiment_pool: list[dict] = []
    today_sentiment_payload: dict[str, dict] = {}

    for c in sentiment_pool_in:
        articles = news_map.get(c["symbol"], [])
        avg_sentiment = None
        if articles:
            c["news"] = articles[0]
            c["news_all"] = articles[:3]
            # Source-weighted mean sentiment (Reuters/BS count more than aggregators)
            weighted_sum = 0.0
            total_weight = 0.0
            for a in articles:
                s = a.get("sentiment")
                if s is None:
                    continue
                w = a.get("weight", SOURCE_WEIGHT_DEFAULT)
                weighted_sum += s * w
                total_weight += w
            if total_weight > 0:
                avg_sentiment = weighted_sum / total_weight
                c["news_sentiment_avg"] = round(avg_sentiment, 3)
                c["news_count"] = len(articles)

        # Strong-negative filter
        if avg_sentiment is not None and avg_sentiment <= SENTIMENT_FILTER_THRESHOLD:
            funnel["negative_sentiment_excluded"] += 1
            continue

        # Sentiment momentum: today vs. mean of prior 3 days
        sent_delta = None
        prior = history_map.get(c["symbol"], [])
        if prior and avg_sentiment is not None:
            prior_avg = sum(prior) / len(prior)
            sent_delta = avg_sentiment - prior_avg
            c["sentiment_3d_avg"] = round(prior_avg, 3)
            c["sentiment_delta"] = round(sent_delta, 3)
            c["sentiment_history_count"] = len(prior)

        # Ranking adjustment = absolute sentiment + delta-momentum (delta gets half weight)
        abs_adj = SENTIMENT_PENALTY_WEIGHT * (avg_sentiment if avg_sentiment is not None else 0.0)
        mom_adj = SENTIMENT_MOMENTUM_WEIGHT * (sent_delta if sent_delta is not None else 0.0)
        adj = abs_adj + mom_adj
        c["sentiment_adjustment"] = round(adj, 4)
        c["sentiment_adj_pp"] = round(adj * 100, 2)
        c["adjusted_score"] = round(c["raw_score"] + adj, 4)
        sentiment_pool.append(c)

        # Capture today's sentiment for persistence (used by future runs as history)
        if avg_sentiment is not None:
            today_sentiment_payload[c["symbol"]] = {
                "avg_sentiment": round(avg_sentiment, 3),
                "count": c.get("news_count", 0),
            }

    # Re-rank survivors by sentiment-adjusted score
    sentiment_pool.sort(key=lambda x: x["adjusted_score"], reverse=True)

    # Persist today's sentiment for tomorrow's momentum calc
    _persist_sentiment(today_sentiment_payload)

    # Build the pool that becomes the publishable list (sentiment-checked picks first,
    # then non-sentiment-checked filtered candidates so we always have something to show)
    publishable = sentiment_pool + filtered[SENTIMENT_FETCH_DEPTH:]

    # Apply soft sector cap BEFORE final top-N slice — forces diversification
    sector_memberships = _fetch_sector_memberships()
    publishable_capped, cap_skipped, cap_breakdown = apply_sector_cap(
        publishable, sector_memberships,
    )
    funnel["sector_cap_skipped"] = cap_skipped
    if cap_breakdown:
        print(f"[scan] sector cap skipped {cap_skipped} picks: {cap_breakdown}")

    regime  = compute_macro_regime(macro, closes)
    sectors = compute_sector_ranking(macro["sectors"])
    n_pub   = adjust_top_n(regime["score"])
    picks   = publishable_capped[:n_pub]

    # Enforce minimum macro-sector diversity — backfill from next-best if needed
    picks, diversity_swapped = ensure_sector_diversity(
        picks, publishable_capped, sector_memberships, n_pub
    )
    if diversity_swapped:
        print(f"[scan] diversity enforcer added {diversity_swapped} picks from underrepresented sectors")
    funnel["diversity_swapped"] = diversity_swapped

    # Strip the intermediate raw_score from final picks (cleaner Firestore docs)
    for p in picks:
        p.pop("raw_score", None)

    print(f"[scan] funnel: {funnel}; ranked: {len(candidates)}; "
          f"after-filters: {len(filtered)}; sentiment-checked: {len(sentiment_pool_in)} "
          f"(−{funnel['negative_sentiment_excluded']} negative); "
          f"regime: {regime['status']} ({regime['score']}); publishing top {n_pub}")
    return {
        "regime": regime,
        "sectors": sectors,
        "sector_memberships": sector_memberships,
        "funnel": funnel,
        "candidates_total": len(candidates),
        "filtered_total": len(filtered),
        "sentiment_checked": len(sentiment_pool_in),
        "picks": picks,
        "n_published": n_pub,
        "backfill": backfill,
        "closes": closes,
        "macro": macro,
    }


# ── Storage / review ──────────────────────────────────────────────────────────

def store_scan(scan: dict) -> None:
    today = datetime.now(IST).strftime("%Y-%m-%d")
    db.collection("daily_picks").document(today).set({
        "date": today,
        "picks": scan["picks"],
        "regime": scan["regime"],
        "funnel": scan["funnel"],
        "candidates_total": scan["candidates_total"],
        "timestamp": firestore.SERVER_TIMESTAMP,
    })


def _compute_pick_reason(pick: dict, current: float, ret_pct: float, status: str,
                         prior_date_str: str, macro: dict | None) -> str:
    """One-line reason a prior pick is currently in the red.
    Tries Gemini first, falls back to a deterministic cascade (news → sector →
    market → technical → idiosyncratic). Returns '' for non-down picks."""
    if ret_pct >= 0 or status in ("1W TARGET", "1M TARGET"):
        return ""

    sym = pick["symbol"]
    sector = pick.get("macro_sector") or pick.get("primary_sector")

    nifty_ret_pct: float | None = None
    sector_ret_pct: float | None = None
    if macro and prior_date_str:
        try:
            prior_d = pd.Timestamp(prior_date_str)
            nifty_s = macro.get("nifty")
            if nifty_s is not None and len(nifty_s) > 0:
                prior_slice = nifty_s[nifty_s.index <= prior_d]
                if len(prior_slice) > 0:
                    n_then = float(prior_slice.iloc[-1])
                    n_now = float(nifty_s.iloc[-1])
                    if n_then > 0:
                        nifty_ret_pct = (n_now / n_then - 1) * 100
            sec_name = MACRO_TO_NIFTY_INDEX.get(sector) if sector else None
            sectors_map = macro.get("sectors") or {}
            if sec_name and sec_name in sectors_map:
                sec_s = sectors_map[sec_name]
                if len(sec_s) > 0:
                    prior_slice = sec_s[sec_s.index <= prior_d]
                    if len(prior_slice) > 0:
                        s_then = float(prior_slice.iloc[-1])
                        s_now = float(sec_s.iloc[-1])
                        if s_then > 0:
                            sector_ret_pct = (s_now / s_then - 1) * 100
        except Exception as e:
            print(f"[reason] macro lookup failed for {sym}: {e}")

    broke: list[str] = []
    ema20, dma50, sl = pick.get("ema20"), pick.get("dma50"), pick.get("stop_loss")
    try:
        if ema20 is not None and current < float(ema20):
            broke.append("20EMA")
        if dma50 is not None and current < float(dma50):
            broke.append("50DMA")
        if sl is not None and current <= float(sl):
            broke.append("SL")
    except (TypeError, ValueError):
        pass

    headlines = [a.get("headline", "") for a in (pick.get("news_all") or []) if a.get("headline")]

    gem = _gemini_explain_drop({
        "symbol": sym,
        "ret_pct": ret_pct,
        "sector": sector,
        "sector_ret_pct": sector_ret_pct,
        "nifty_ret_pct": nifty_ret_pct,
        "broke_levels": broke,
        "headlines": headlines,
        "status": status,
    })
    if gem:
        return gem

    # Deterministic fallback cascade
    for art in (pick.get("news_all") or []):
        s = art.get("sentiment")
        if s is not None and s <= -0.3:
            h = art.get("headline", "")
            return f"News: {h[:80]}" + ("…" if len(h) > 80 else "")
    if sector_ret_pct is not None and sector_ret_pct <= -1.0:
        return f"Sector weak: {sector} {sector_ret_pct:+.2f}%"
    if nifty_ret_pct is not None and nifty_ret_pct <= -0.75:
        return f"Broad market: NIFTY {nifty_ret_pct:+.2f}%"
    if broke:
        return f"Broke {', '.join(broke)}"
    return f"Idiosyncratic ({ret_pct:+.2f}%)"


def review_last_picks(closes: dict[str, pd.Series],
                      macro: dict | None = None) -> str:
    """HTML table reviewing the most recent prior day's picks vs. current price + level hits."""
    today = datetime.now(IST).strftime("%Y-%m-%d")
    docs = (
        db.collection("daily_picks")
        .where("date", "<", today)
        .order_by("date", direction=firestore.Query.DESCENDING)
        .limit(1)
        .stream()
    )
    doc = next(iter(docs), None)
    if doc is None:
        return "<p style='font-family:Arial,sans-serif;'>No previous data available.</p>"

    data = doc.to_dict()
    prior_date = data.get("date", "?")
    prior_picks = data.get("picks", [])
    if not prior_picks:
        return (
            "<p style='font-family:Arial,sans-serif;'>"
            f"No picks recorded on {prior_date}.</p>"
        )

    rows = []
    for p in prior_picks:
        sym = p.get("symbol")
        entry = p.get("entry") or p.get("entry_close")
        sl = p.get("stop_loss")
        tw = p.get("target_week")
        tm = p.get("target_month")
        setup = p.get("setup", "")
        series = closes.get(sym)
        if series is None or series.empty or entry is None:
            rows.append(
                f"<tr><td><b>{sym}</b></td>"
                "<td colspan='11' style='color:#888;'>no quote available</td></tr>"
            )
            continue
        current = float(series.iloc[-1])
        ret = (current / float(entry) - 1) * 100
        status, bg = "OPEN", "#ffffff"
        if sl is not None and current <= sl:
            status, bg = "SL HIT", "#fde2e2"
        elif tm is not None and current >= tm:
            status, bg = "1M TARGET", "#bdf0c8"
        elif tw is not None and current >= tw:
            status, bg = "1W TARGET", "#d4f4dc"
        ret_color = "#070" if ret >= 0 else "#b00"

        reason = _compute_pick_reason(p, current, ret, status, prior_date, macro)
        reason_cell = (
            f"<td style='font-size:12px;color:#555;max-width:260px;'>{reason}</td>"
            if reason else
            "<td style='text-align:center;color:#bbb;'>—</td>"
        )

        # Progress to target: (current - entry) / (target - entry). 0=entry, 100=target hit.
        def _progress_pct(target_val):
            if target_val is None or entry is None:
                return None
            denom = float(target_val) - float(entry)
            if denom == 0:
                return None
            return (current - float(entry)) / denom * 100

        def _progress_cell(pp):
            if pp is None:
                return "<td style='text-align:right;color:#aaa;'>—</td>"
            # Color tiers: red < 0, amber 0-50, light-green 50-100, dark-green ≥ 100
            if pp >= 100:
                color, weight = "#0a7d2c", "bold"
            elif pp >= 50:
                color, weight = "#5a9c3a", "normal"
            elif pp >= 0:
                color, weight = "#a35f00", "normal"
            else:
                color, weight = "#b00", "normal"
            return (
                f"<td style='text-align:right;color:{color};font-weight:{weight};'>"
                f"{pp:+.0f}%</td>"
            )

        prog_w = _progress_pct(tw)
        prog_m = _progress_pct(tm)

        rows.append(
            f"<tr style='background:{bg};'>"
            f"<td><b>{sym}</b></td>"
            f"<td style='font-size:11px;color:#555;'>{setup}</td>"
            f"<td style='text-align:right;'>{entry}</td>"
            f"<td style='text-align:right;'>{round(current, 2)}</td>"
            f"<td style='text-align:right;color:{ret_color};'><b>{ret:+.2f}%</b></td>"
            f"{_progress_cell(prog_w)}"
            f"{_progress_cell(prog_m)}"
            f"<td style='text-align:right;'>{sl if sl is not None else '-'}</td>"
            f"<td style='text-align:right;'>{tw if tw is not None else '-'}</td>"
            f"<td style='text-align:right;'>{tm if tm is not None else '-'}</td>"
            f"<td><b>{status}</b></td>"
            f"{reason_cell}"
            "</tr>"
        )
    headers = ["Symbol", "Setup", "Entry", "Now", "Δ%", "% to 1W", "% to 1M",
               "SL", "1W Tgt", "1M Tgt", "Status", "Reason (if down)"]
    th = "".join(f"<th style='padding:6px 8px;'>{h}</th>" for h in headers)
    return (
        f"<h3 style='font-family:Arial,sans-serif;margin:18px 0 6px;'>"
        f"Review of picks from {prior_date}</h3>"
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px;'"
        " border='1' cellspacing='0' cellpadding='5'>"
        f"<thead><tr style='background:#1f4e79;color:#fff;'>{th}</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table>"
    )


# ── Email ─────────────────────────────────────────────────────────────────────

def send_email(html_content: str, subject: str | None = None) -> None:
    if not (SMTP_USER and SMTP_PASSWORD and TO_EMAIL):
        raise RuntimeError("SMTP credentials or recipient not configured.")
    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject or f"NSE Swing Daily Report - {datetime.now(IST):%Y-%m-%d}"
    msg["From"] = SMTP_USER
    msg["To"] = TO_EMAIL
    msg.attach(MIMEText("This report is best viewed in an HTML-capable mail client.", "plain"))
    msg.attach(MIMEText(html_content, "html"))
    with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
        server.starttls()
        server.login(SMTP_USER, SMTP_PASSWORD)
        server.send_message(msg)


SETUP_COLORS = {
    "FRESH-CROSS": "#1f6feb",
    "BREAKOUT":    "#0a7d2c",
    "PULLBACK":    "#a35f00",
    "TREND":       "#555",
}


def _sentiment_color(score: float | None) -> str:
    if score is None:
        return "#888"
    if score >= NEWS_SENTIMENT_POS:
        return "#070"
    if score <= NEWS_SENTIMENT_NEG:
        return "#b00"
    return "#888"


def _sentiment_label(score: float | None) -> str:
    """Human-readable tone for the news table column."""
    if score is None:
        return "—"
    if score >= NEWS_SENTIMENT_POS:
        return "📈 Positive"
    if score <= NEWS_SENTIMENT_NEG:
        return "📉 Negative"
    return "➖ Neutral"


def _sentiment_chip(score: float | None, count: int | None,
                    adj_pp: float | None = None,
                    delta: float | None = None) -> str:
    """Inline chip: sentiment + (optional) 3d-delta arrow + adjustment + article count."""
    if score is None:
        return ""
    color = _sentiment_color(score)
    label = f"{score:+.2f}"
    if delta is not None:
        arrow = "↗" if delta > 0.05 else ("↘" if delta < -0.05 else "→")
        label += f" {arrow}{delta:+.2f}"
    if adj_pp is not None and abs(adj_pp) >= 0.5:
        label += f" → {adj_pp:+.1f}pp"
    if count and count > 1:
        label += f" · {count}"
    return (
        f"<div style='font-size:10px;color:{color};margin-top:2px;font-weight:bold;'>"
        f"news {label}</div>"
    )


def _news_lines_html(items: list[str], empty: str = "—", *, max_width: str | None = None,
                     color: str | None = None, font_weight: str | None = None) -> str:
    if not items:
        return f"<span style='color:#888;'>{empty}</span>"
    style_bits = ["margin:0;"]
    if max_width:
        style_bits.append(f"max-width:{max_width};")
    if color:
        style_bits.append(f"color:{color};")
    if font_weight:
        style_bits.append(f"font-weight:{font_weight};")
    item_style = "".join(style_bits)
    return "".join(
        f"<div style='{item_style}'>{item}</div>"
        for item in items
    )


def _pick_news_columns_html(pick: dict) -> tuple[str, str, str, str]:
    articles = pick.get("news_all") or ([pick["news"]] if pick.get("news") else [])
    avg_sent = pick.get("news_sentiment_avg")
    sent_color = _sentiment_color(avg_sent)
    sentiment_html = (
        f"<span style='color:{sent_color};font-weight:bold;'>"
        f"{avg_sent:+.2f}</span>"
        if avg_sent is not None else
        "<span style='color:#888;'>—</span>"
    )
    if pick.get("news_count"):
        sentiment_html += (
            f"<div style='font-size:10px;color:#666;margin-top:2px;'>"
            f"{pick['news_count']} article{'s' if pick['news_count'] != 1 else ''}</div>"
        )

    headlines: list[str] = []
    tones: list[str] = []
    sources: list[str] = []
    for a in articles[:3]:
        headline = (a.get("headline") or "—").strip()
        if len(headline) > 110:
            headline = headline[:107] + "…"
        link = a.get("url") or a.get("link")
        if link:
            headline = f"<a href='{link}' style='color:#1f4e79;text-decoration:none;'>{headline}</a>"
        headlines.append(headline)

        tone_score = a.get("sentiment")
        tone_color = _sentiment_color(tone_score)
        tone_label = _sentiment_label(tone_score)
        tones.append(f"<span style='color:{tone_color};'>{tone_label}</span>")

        provider = a.get("provider", "")
        provider_badge = (
            "<span style='background:#eef;color:#1f4e79;font-size:9px;"
            "padding:1px 4px;border-radius:3px;margin-right:4px;'>MX</span>"
            if provider == "marketaux" else
            "<span style='background:#fff8e0;color:#a35f00;font-size:9px;"
            "padding:1px 4px;border-radius:3px;margin-right:4px;'>G</span>"
            if provider == "google" else ""
        )
        source = (a.get("source") or "—").strip()
        sources.append(f"{provider_badge}{source}")

    return (
        sentiment_html,
        _news_lines_html(headlines, max_width="320px"),
        _news_lines_html(tones, color=None, font_weight="bold"),
        _news_lines_html(sources),
    )


def _picks_table_html(picks: list[dict], include_news_columns: bool = False) -> str:
    if not picks:
        return (
            "<p style='font-family:Arial,sans-serif;'>"
            "(no stocks passed quality floors today)</p>"
        )
    rows = []
    for i, p in enumerate(picks, 1):
        setup = p.get("setup", "TREND")
        setup_color = SETUP_COLORS.get(setup, "#555")
        # Earnings tag — only shows if we have data and it's beyond exclusion window
        earn_tag = ""
        if "earnings_in_days" in p:
            d = p["earnings_in_days"]
            warn_color = "#a35f00" if d <= 14 else "#888"
            earn_tag = (
                f"<div style='font-size:10px;color:{warn_color};margin-top:2px;'>"
                f"📅 results in {d}d ({p.get('earnings_date','')})"
                "</div>"
            )
        sentiment_tag = "" if include_news_columns else _sentiment_chip(
            p.get("news_sentiment_avg"),
            p.get("news_count"),
            p.get("sentiment_adj_pp"),
            p.get("sentiment_delta"),
        )
        # ADR overnight chip — only present on morning-brief picks with a US-listed ADR
        adr_tag = ""
        adr_chg = p.get("adr_change_pct")
        if adr_chg is not None:
            adr_color = "#070" if adr_chg > 0.1 else "#b00" if adr_chg < -0.1 else "#555"
            arrow = "▲" if adr_chg > 0.1 else "▼" if adr_chg < -0.1 else "■"
            adr_tag = (
                f"<div style='font-size:10px;color:{adr_color};margin-top:2px;font-weight:bold;'>"
                f"ADR {p.get('adr_ticker','')} {arrow} {adr_chg:+.2f}%"
                "</div>"
            )
        news_cells = ""
        if include_news_columns:
            sentiment_html, headlines_html, tones_html, sources_html = _pick_news_columns_html(p)
            news_cells = (
                f"<td style='vertical-align:top;text-align:right;white-space:nowrap;'>{sentiment_html}</td>"
                f"<td style='vertical-align:top;'>{headlines_html}</td>"
                f"<td style='vertical-align:top;white-space:nowrap;'>{tones_html}</td>"
                f"<td style='vertical-align:top;white-space:nowrap;'>{sources_html}</td>"
            )

        rows.append(
            "<tr>"
            f"<td style='text-align:right;vertical-align:top;'>{i}</td>"
            f"<td style='vertical-align:top;'><b>{p['symbol']}</b>{adr_tag}{sentiment_tag}{earn_tag}</td>"
            f"<td style='color:{setup_color};font-weight:bold;font-size:11px;vertical-align:top;'>{setup}</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['entry']}</td>"
            f"<td style='text-align:right;color:#b00;vertical-align:top;'>"
            f"{p['stop_loss']} ({p['sl_pct']:+.1f}%)</td>"
            f"<td style='text-align:right;vertical-align:top;'>"
            f"{p['target_week']} ({p['target_week_pct']:+.1f}%)</td>"
            f"<td style='text-align:right;color:#070;vertical-align:top;'>"
            f"{p['target_month']} ({p['target_month_pct']:+.1f}%)</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['rr_month']}</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['z']:+.2f}</td>"
            f"<td style='text-align:right;vertical-align:top;color:"
            f"{'#070' if p.get('dod_pct', 0) >= 0 else '#b00'};font-weight:bold;'>"
            f"{p.get('dod_pct', 0):+.2f}%</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['ret_21d_pct']:+.1f}%</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['extension_pct']:+.1f}%</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['atr_pct']}%</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['turnover_cr']}</td>"
            f"{news_cells}"
            "</tr>"
        )
    headers = [
        "#", "Symbol", "Setup", "Entry", "Stop Loss", "1W Target", "1M Target",
        "RR (1M)", "Z", "DoD", "21d Ret", "Ext vs 20EMA", "ATR %", "Liq ₹Cr",
    ]
    if include_news_columns:
        headers.extend(["Sentiment", "Headlines", "Tone", "Source"])
    th = "".join(f"<th style='padding:6px 8px;'>{h}</th>" for h in headers)
    return (
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px;'"
        " border='1' cellspacing='0' cellpadding='5'>"
        f"<thead><tr style='background:#1f4e79;color:#fff;'>{th}</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table>"
    )


def _news_section_html(picks: list[dict]) -> str:
    """Per-pick news with sentiment colors + tone label. Up to 3 articles per symbol."""
    rows = []
    for p in picks:
        articles = p.get("news_all") or ([p["news"]] if p.get("news") else [])
        if not articles:
            rows.append(
                "<tr>"
                f"<td style='padding:4px 8px;'><b>{p['symbol']}</b></td>"
                "<td colspan='4' style='padding:4px 8px;color:#aaa;font-size:12px;'>no recent news</td>"
                "</tr>"
            )
            continue
        for idx, a in enumerate(articles):
            h = a.get("headline", "")
            if len(h) > 120:
                h = h[:117] + "…"
            link = a.get("url") or a.get("link") or "#"
            sent = a.get("sentiment")
            sent_color = _sentiment_color(sent)
            sent_badge = f"{sent:+.2f}" if sent is not None else "—"
            tone_label = _sentiment_label(sent)
            sym_cell = f"<b>{p['symbol']}</b>" if idx == 0 else ""
            provider = a.get("provider", "")
            provider_badge = (
                "<span style='background:#eef;color:#1f4e79;font-size:9px;"
                "padding:1px 4px;border-radius:3px;margin-right:4px;'>MX</span>"
                if provider == "marketaux" else
                "<span style='background:#fff8e0;color:#a35f00;font-size:9px;"
                "padding:1px 4px;border-radius:3px;margin-right:4px;'>G</span>"
                if provider == "google" else ""
            )
            rows.append(
                "<tr>"
                f"<td style='padding:4px 8px;vertical-align:top;width:90px;'>{sym_cell}</td>"
                f"<td style='padding:4px 8px;vertical-align:top;width:55px;text-align:right;"
                f"color:{sent_color};font-weight:bold;font-size:11px;'>{sent_badge}</td>"
                f"<td style='padding:4px 8px;vertical-align:top;width:90px;"
                f"color:{sent_color};font-weight:bold;font-size:11px;white-space:nowrap;'>{tone_label}</td>"
                "<td style='padding:4px 8px;font-size:12px;'>"
                f"{provider_badge}"
                f"<a href='{link}' style='color:#1f4e79;text-decoration:none;'>{h}</a>"
                "</td>"
                "<td style='padding:4px 8px;color:#888;font-size:11px;white-space:nowrap;'>"
                f"{a.get('source','')}</td>"
                "</tr>"
            )
    if not rows:
        return ""
    return (
        "<h3 style='font-family:Arial,sans-serif;margin:18px 0 6px;'>"
        "Headlines &amp; Sentiment — top picks (Marketaux)</h3>"
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px;width:100%;'"
        " border='1' cellspacing='0' cellpadding='0'>"
        "<thead><tr style='background:#1f4e79;color:#fff;'>"
        "<th style='padding:4px 8px;text-align:left;'>Symbol</th>"
        "<th style='padding:4px 8px;text-align:right;'>Sent.</th>"
        "<th style='padding:4px 8px;text-align:left;'>Tone</th>"
        "<th style='padding:4px 8px;text-align:left;'>Headline</th>"
        "<th style='padding:4px 8px;text-align:left;'>Source</th>"
        f"</tr></thead><tbody>{''.join(rows)}</tbody></table>"
    )


def _funnel_html(funnel: dict, ranked: int, after_filters: int) -> str:
    asm = funnel.get("surveillance_excluded", 0)
    earn = funnel.get("earnings_excluded", 0)
    neg = funnel.get("negative_sentiment_excluded", 0)
    cap = funnel.get("sector_cap_skipped", 0)
    extras = ""
    if asm or earn:
        extras = f" → −{asm} ASM/GSM → −{earn} pre-earnings → {after_filters} eligible"
    if neg:
        extras += f" → −{neg} negative-sentiment"
    if cap:
        extras += f" → −{cap} sector-cap"
    return (
        "<p style='font-family:Arial,sans-serif;font-size:13px;color:#555;margin:10px 0 4px;'>"
        f"<b>Funnel:</b> {funnel['universe']} universe → {funnel['frames']} with data → "
        f"{funnel['history']} ≥100d history → {funnel['trend']} 9/20 momentum → "
        f"{funnel['liquid']} liquid → {ranked} ranked{extras}"
        "</p>"
    )


def _build_morning_positive_potentials(closes: dict[str, pd.Series],
                                       turns: dict[str, pd.Series]) -> list[dict]:
    """Top positive-news candidates from the NIFTY 500 technical universe.

    Morning run uses the latest stored bhavcopy close, then overlays fresh news
    sentiment to rank same-day opportunity candidates.
    """
    funnel = {
        "universe": len(closes),
        "frames": len(closes),
        "history": 0,
        "trend": 0,
        "liquid": 0,
    }
    candidates: list[dict] = []
    for sym, close in closes.items():
        try:
            turn = turns.get(sym)
            if turn is None:
                continue
            scored = _score_one(sym, close, turn, funnel)
            if scored:
                candidates.append(scored)
        except Exception as e:
            print(f"[morning-potentials] skip {sym}: {e}")

    if not candidates:
        return []

    scores = pd.Series([c["raw_score"] for c in candidates])
    mean, std = float(scores.mean()), float(scores.std())
    for c in candidates:
        c["z"] = round((c["raw_score"] - mean) / std, 2) if std > 0 else 0.0
    candidates.sort(key=lambda x: x["z"], reverse=True)

    surveillance = _fetch_surveillance_lists()
    earnings = _fetch_earnings_calendar()
    today_d = datetime.now(IST).date()
    filtered: list[dict] = []
    for c in candidates:
        sym = c["symbol"]
        if sym in surveillance:
            continue
        e_date = earnings.get(sym)
        if e_date is not None:
            days_to = (e_date - today_d).days
            c["earnings_in_days"] = days_to
            c["earnings_date"] = e_date.strftime("%d-%b")
            if 0 <= days_to <= EARNINGS_EXCLUSION_DAYS:
                continue
        filtered.append(c)

    if not filtered:
        return []

    pool_symbols = [c["symbol"] for c in filtered]
    news_map = _fetch_news_marketaux(pool_symbols)
    missing = [s for s in pool_symbols if s not in news_map][:MORNING_GOOGLE_FALLBACK_LIMIT]
    if missing:
        print(f"[morning-potentials] {len(missing)} symbols missed by Marketaux, trying Google: {missing}")
        for sym, articles in _fetch_news_google(missing).items():
            news_map[sym] = articles

    history_map = _load_sentiment_history(pool_symbols)
    positives: list[dict] = []
    today_sentiment_payload: dict[str, dict] = {}

    for c in filtered:
        articles = news_map.get(c["symbol"], [])
        if not articles:
            continue

        c["news"] = articles[0]
        c["news_all"] = articles[:3]

        weighted_sum = 0.0
        total_weight = 0.0
        for a in articles:
            s = a.get("sentiment")
            if s is None:
                continue
            w = a.get("weight", SOURCE_WEIGHT_DEFAULT)
            weighted_sum += s * w
            total_weight += w
        if total_weight <= 0:
            continue

        avg_sentiment = weighted_sum / total_weight
        if avg_sentiment <= 0:
            continue

        c["news_sentiment_avg"] = round(avg_sentiment, 3)
        c["news_count"] = len(articles)

        sent_delta = None
        prior = history_map.get(c["symbol"], [])
        if prior:
            prior_avg = sum(prior) / len(prior)
            sent_delta = avg_sentiment - prior_avg
            c["sentiment_3d_avg"] = round(prior_avg, 3)
            c["sentiment_delta"] = round(sent_delta, 3)
            c["sentiment_history_count"] = len(prior)

        abs_adj = SENTIMENT_PENALTY_WEIGHT * avg_sentiment
        mom_adj = SENTIMENT_MOMENTUM_WEIGHT * (sent_delta if sent_delta is not None else 0.0)
        adj = abs_adj + mom_adj
        c["sentiment_adjustment"] = round(adj, 4)
        c["sentiment_adj_pp"] = round(adj * 100, 2)
        c["adjusted_score"] = round(c["raw_score"] + adj, 4)
        c["morning_rank_score"] = round((avg_sentiment * 100) + (c.get("z", 0.0) * 10) + (adj * 100), 2)
        positives.append(c)
        today_sentiment_payload[c["symbol"]] = {
            "avg_sentiment": round(avg_sentiment, 3),
            "count": c.get("news_count", 0),
        }

    if not positives:
        return []

    positives.sort(
        key=lambda x: (
            x.get("news_sentiment_avg", 0.0),
            x.get("morning_rank_score", 0.0),
            x.get("adjusted_score", 0.0),
        ),
        reverse=True,
    )

    _persist_sentiment(today_sentiment_payload)

    sector_memberships = _fetch_sector_memberships()
    capped, _, _ = apply_sector_cap(positives, sector_memberships)
    top, diversity_swapped = ensure_sector_diversity(
        capped[:MORNING_TOP_N], capped, sector_memberships, MORNING_TOP_N
    )
    if diversity_swapped:
        print(f"[morning-potentials] diversity enforcer added {diversity_swapped} picks from underrepresented sectors")
    for p in top:
        p.pop("raw_score", None)
    return top


def _morning_potentials_table_html(picks: list[dict]) -> str:
    if not picks:
        return (
            "<p style='font-family:Arial,sans-serif;font-size:13px;color:#666;'>"
            "No positive-news candidates qualified this morning.</p>"
        )

    rows = []
    for i, p in enumerate(picks, 1):
        best = p.get("news") or {}
        headline = (best.get("headline") or "—").strip()
        if len(headline) > 120:
            headline = headline[:117] + "…"
        link = best.get("url") or best.get("link")
        if link:
            headline = f"<a href='{link}' style='color:#1f4e79;text-decoration:none;'>{headline}</a>"

        tone_score = best.get("sentiment")
        if tone_score is None:
            tone_score = p.get("news_sentiment_avg")
        tone_color = _sentiment_color(tone_score)
        tone_label = _sentiment_label(tone_score)
        setup = p.get("setup", "TREND")
        setup_color = SETUP_COLORS.get(setup, "#555")
        sector = p.get("primary_sector", "Other")

        rows.append(
            "<tr>"
            f"<td style='text-align:right;vertical-align:top;'>{i}</td>"
            f"<td style='vertical-align:top;'><b>{p['symbol']}</b></td>"
            f"<td style='vertical-align:top;'>{sector}</td>"
            f"<td style='vertical-align:top;color:{setup_color};font-weight:bold;font-size:11px;'>{setup}</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['entry']}</td>"
            f"<td style='text-align:right;vertical-align:top;color:{_sentiment_color(p.get('news_sentiment_avg'))};font-weight:bold;'>"
            f"{p.get('news_sentiment_avg', 0):+.2f}</td>"
            f"<td style='vertical-align:top;color:{tone_color};font-weight:bold;white-space:nowrap;'>{tone_label}</td>"
            f"<td style='vertical-align:top;max-width:340px;'>{headline}</td>"
            f"<td style='vertical-align:top;white-space:nowrap;'>{best.get('source', '—')}</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p['target_week']} ({p['target_week_pct']:+.1f}%)</td>"
            f"<td style='text-align:right;vertical-align:top;'>{p.get('morning_rank_score', 0):+.1f}</td>"
            "</tr>"
        )

    headers = [
        "#", "Symbol", "Sector", "Setup", "Entry", "Sentiment", "Tone",
        "Top Headline", "Source", "1W Target", "Potential Score",
    ]
    th = "".join(f"<th style='padding:6px 8px;'>{h}</th>" for h in headers)
    return (
        "<h3 style='margin:18px 0 6px;'>NIFTY 500 Positive News Potentials</h3>"
        "<p style='font-family:Arial,sans-serif;font-size:12px;color:#555;margin:0 0 8px;'>"
        "Filtered from the NIFTY 500 using the existing 9/20 EMA momentum and liquidity rules, "
        "then ranked by fresh positive news sentiment.</p>"
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px;width:100%;'"
        " border='1' cellspacing='0' cellpadding='5'>"
        f"<thead><tr style='background:#1f4e79;color:#fff;'>{th}</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table>"
    )


def _macro_dashboard_html(regime: dict, n_pub: int) -> str:
    """Top-of-email macro dashboard: score, key indicators, regime breakdown."""
    score = regime["score"]
    status = regime["status"]
    color = regime["color"]

    # Headline strip
    nifty = regime.get("nifty_close")
    vix = regime.get("vix")
    breadth = regime.get("breadth") or {}
    pct50 = breadth.get("pct_above_50")
    fii_5d = regime.get("fii_5d")
    dii_5d = regime.get("dii_5d")
    fii_today = regime.get("fii_today")
    dii_today = regime.get("dii_today")

    def _fmt_cr(v):
        if v is None:
            return "n/a"
        return f"₹{v:+,.0f}cr"

    def _fmt_pct(v):
        return f"{v:.0%}" if v is not None else "n/a"

    headline = (
        f"NIFTY <b>{nifty:.0f}</b>" if nifty is not None else "NIFTY n/a"
    )
    headline += (
        f" · VIX <b>{vix:.1f}</b>" if vix is not None else " · VIX n/a"
    )
    headline += f" · Breadth(>50DMA) <b>{_fmt_pct(pct50)}</b>"
    headline += f" · FII 1d <b>{_fmt_cr(fii_today)}</b> / 5d <b>{_fmt_cr(fii_5d)}</b>"
    headline += f" · DII 1d <b>{_fmt_cr(dii_today)}</b> / 5d <b>{_fmt_cr(dii_5d)}</b>"

    rows = []
    for b in regime["breakdown"]:
        pts = b["points"]
        pcolor = "#070" if pts > 0 else "#b00" if pts < 0 else "#555"
        rows.append(
            "<tr>"
            f"<td style='padding:3px 8px;'>{b['label']}</td>"
            f"<td style='padding:3px 8px;color:#555;'>{b['value']}</td>"
            f"<td style='padding:3px 8px;text-align:right;color:{pcolor};font-weight:bold;'>"
            f"{pts:+d}</td>"
            "</tr>"
        )
    breakdown_tbl = (
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:12px;margin:4px 0 0;'>"
        "<thead><tr style='background:#eef;'>"
        "<th style='padding:3px 8px;text-align:left;'>Signal</th>"
        "<th style='padding:3px 8px;text-align:left;'>Value</th>"
        "<th style='padding:3px 8px;text-align:right;'>Pts</th>"
        f"</tr></thead><tbody>{''.join(rows)}</tbody></table>"
    )

    sizing_note = ""
    if status == "RISK-OFF":
        sizing_note = (
            f" · publishing top <b>{n_pub}</b> only · use half-size + tight stops"
        )
    elif status == "NEUTRAL":
        sizing_note = f" · publishing top <b>{n_pub}</b> · normal sizing, watch VIX"
    else:
        sizing_note = f" · publishing top <b>{n_pub}</b> · full sizing"

    return (
        "<div style='font-family:Arial,sans-serif;border:1px solid #ddd;padding:10px 14px;margin:8px 0 14px;background:#fafbff;'>"
        "<div style='font-size:15px;margin-bottom:6px;'>"
        "<b>Macro Regime:</b> "
        f"<span style='color:{color};font-weight:bold;font-size:18px;'>{status}</span> "
        f"<span style='color:#555;'>(score {score}/100)</span>"
        f"{sizing_note}"
        "</div>"
        f"<div style='font-size:13px;color:#333;margin:4px 0;'>{headline}</div>"
        f"{breakdown_tbl}"
        "</div>"
    )


WEAK_MARKET_THRESHOLD = 30  # below this many momentum-eligible stocks = weak-market warning


def _weak_market_banner_html(funnel: dict) -> str:
    """Warn loudly when the universe is barely passing the momentum gate."""
    n = funnel.get("trend", 0)
    if n >= WEAK_MARKET_THRESHOLD:
        return ""
    return (
        "<div style='font-family:Arial,sans-serif;border:2px solid #b00;background:#fde2e2;"
        "padding:10px 14px;margin:10px 0;border-radius:4px;'>"
        f"<b style='color:#b00;font-size:14px;'>⚠ WEAK MARKET</b>"
        f"<span style='font-size:13px;color:#444;'>"
        f" — only <b>{n}</b> stocks passed the 9/20 EMA momentum gate "
        f"(healthy markets show 100–300). Consider sitting out or trading half-size with tight stops."
        "</span>"
        "</div>"
    )


def _filters_footer_html() -> str:
    """Compact summary of every threshold the system is using right now."""
    sl_pct = int((1 - 1 / (1 + ATR_SL_MULT * 0.02)) * 100)  # rough indicator
    domains_status = f"ON ({len(MARKETAUX_DOMAINS)} sources)" if MARKETAUX_DOMAINS else "OFF"
    match_status = f"≥ {MARKETAUX_MIN_MATCH_SCORE}" if MARKETAUX_MIN_MATCH_SCORE > 0 else "OFF"
    rows = [
        ("Universe",
         f"NIFTY 500 · min history {MIN_HISTORY}d · min liquidity ₹{int(MIN_TURNOVER_INR/1e7)}Cr ({TURNOVER_WINDOW}d avg)"),
        ("Momentum gate",
         f"Close &gt; 9EMA &gt; 20EMA · 20EMA rising (5d) · Close ≥ 50DMA × 0.95"),
        ("Ranking",
         f"{MOMENTUM_DAYS}d return − {EXTENSION_PENALTY}× max(0, ext% − {EXTENSION_THRESHOLD:.0%})"),
        ("Stops &amp; targets",
         f"SL: max(20EMA × 0.99, entry − {ATR_SL_MULT}× ATR) · 1W: +{ATR_TGT_WEEK_MULT}× ATR · 1M: +{ATR_TGT_MONTH_MULT}× ATR"),
        ("Event filters",
         f"Earnings ≤ {EARNINGS_EXCLUSION_DAYS}d → exclude · ASM/GSM → exclude · Sentiment ≤ {SENTIMENT_FILTER_THRESHOLD} → exclude"),
        ("News (Marketaux)",
         f"countries=in · suffix={','.join(MARKETAUX_SUFFIXES)} · lookback={NEWS_LOOKBACK_HOURS}h · "
         f"min_match_score={match_status} · domains_whitelist={domains_status}"),
        ("Sentiment scoring",
         f"Source-weighted avg · absolute weight ±{SENTIMENT_PENALTY_WEIGHT} · "
         f"3d momentum weight ±{SENTIMENT_MOMENTUM_WEIGHT}"),
        ("Macro regime",
         f"VIX bands &lt; {VIX_LOW} / &gt; {VIX_HIGH} · "
         f"Breadth bands &lt; {int(BREADTH_WEAK*100)}% / &gt; {int(BREADTH_STRONG*100)}% · "
         f"FII 5d bull/bear ±₹{FII_5D_BULL_CR}Cr"),
        ("Diversification",
         f"{len(CORRELATED_SECTOR_GROUPS)} correlated macro-buckets · default cap "
         f"{MAX_PICKS_PER_SECTOR}/bucket · tight caps: "
         f"{ ', '.join(f'{k} ≤{v}' for k, v in SECTOR_CUSTOM_CAPS.items()) } · "
         f"min {MIN_DISTINCT_SECTORS} distinct buckets enforced"),
        ("Publishing",
         f"Top {TOP_N} (always — macro card flags regime; you size positions)"),
    ]
    body = "".join(
        f"<tr>"
        f"<td style='padding:3px 10px 3px 0;font-weight:bold;color:#555;white-space:nowrap;vertical-align:top;'>{k}</td>"
        f"<td style='padding:3px 0;font-family:Consolas,monospace;font-size:11px;color:#333;'>{v}</td>"
        f"</tr>"
        for k, v in rows
    )
    return (
        "<details style='font-family:Arial,sans-serif;margin:18px 0 6px;'>"
        "<summary style='cursor:pointer;color:#555;font-size:12px;font-weight:bold;'>Filters applied (click to expand)</summary>"
        "<table style='border-collapse:collapse;margin:6px 0 0;'>"
        f"<tbody>{body}</tbody></table>"
        "</details>"
    )


def _sector_table_html(sectors: list[dict]) -> str:
    if not sectors:
        return ""
    top    = sectors[:5]
    bottom = sectors[-5:]

    def _row(s: dict, rank_color: str) -> str:
        c5  = "#070" if s["ret_5d_pct"]  >= 0 else "#b00"
        c21 = "#070" if s["ret_21d_pct"] >= 0 else "#b00"
        return (
            "<tr>"
            f"<td style='padding:3px 8px;border-left:4px solid {rank_color};'><b>{s['name']}</b></td>"
            f"<td style='padding:3px 8px;text-align:right;color:{c5};'>{s['ret_5d_pct']:+.2f}%</td>"
            f"<td style='padding:3px 8px;text-align:right;color:{c21};'>{s['ret_21d_pct']:+.2f}%</td>"
            "</tr>"
        )

    rows = "".join(_row(s, "#0a7d2c") for s in top)
    rows += "<tr><td colspan='3' style='padding:4px 0;color:#888;font-size:11px;text-align:center;'>… lagging ↓</td></tr>"
    rows += "".join(_row(s, "#b00") for s in bottom)
    return (
        "<h3 style='font-family:Arial,sans-serif;margin:18px 0 6px;'>"
        "Sector Rotation — top 5 leading / bottom 5 lagging (21d)</h3>"
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px;'"
        " border='1' cellspacing='0' cellpadding='4'>"
        "<thead><tr style='background:#1f4e79;color:#fff;'>"
        "<th style='padding:4px 8px;text-align:left;'>Sector</th>"
        "<th style='padding:4px 8px;'>5d</th>"
        "<th style='padding:4px 8px;'>21d</th>"
        f"</tr></thead><tbody>{rows}</tbody></table>"
    )


def _sector_concentration_html(picks: list[dict], memberships: dict) -> str:
    """Render the sector-diversification panel with banner + horizontal bars.
    Empty string if no picks or no memberships available."""
    if not picks:
        return ""
    if not memberships:
        return (
            "<p style='font-family:Arial,sans-serif;font-size:12px;color:#888;'>"
            "Sector concentration check: sector membership data unavailable "
            "(NSE constituent lists failed to fetch)</p>"
        )

    counts = compute_sector_concentration(picks, memberships)
    total = sum(c for _, c in counts)
    if total == 0:
        return ""
    top_sector, top_count = counts[0]
    top_share = top_count / total

    # Banner
    if top_share >= SECTOR_CONC_CRIT:
        banner_color, banner_bg, banner_icon = "#b00", "#fde2e2", "⚠"
        banner_msg = (f"HIGH CONCENTRATION — <b>{int(top_share*100)}%</b> of picks "
                      f"({top_count}/{total}) are in <b>{top_sector}</b>. "
                      "Consider trimming to ≤30% any single sector.")
    elif top_share >= SECTOR_CONC_WARN:
        banner_color, banner_bg, banner_icon = "#a35f00", "#fff3e0", "⚠"
        banner_msg = (f"Moderate concentration — {int(top_share*100)}% of picks "
                      f"({top_count}/{total}) are in <b>{top_sector}</b>. Watch for cluster risk.")
    else:
        banner_color, banner_bg, banner_icon = "#070", "#e8f5e9", "✓"
        banner_msg = (f"Well diversified — top sector <b>{top_sector}</b> "
                      f"holds {int(top_share*100)}% of picks. No cluster risk.")

    banner = (
        f"<p style='font-family:Arial,sans-serif;font-size:13px;color:{banner_color};"
        f"background:{banner_bg};padding:8px 12px;margin:8px 0;border-radius:4px;'>"
        f"<b>{banner_icon} {banner_msg}</b></p>"
    )

    # Macro-sector coverage badge
    macro_buckets_covered = {
        p.get("macro_sector") or _resolve_macro_sector(_pick_primary_sector(p["symbol"], memberships))
        for p in picks
    }
    macro_buckets_covered.discard("Other")
    n_buckets = len(macro_buckets_covered)
    bucket_color = (
        "#070" if n_buckets >= MIN_DISTINCT_SECTORS else
        "#a35f00" if n_buckets >= MIN_DISTINCT_SECTORS - 2 else "#b00"
    )
    bucket_names = ", ".join(sorted(macro_buckets_covered)) or "—"
    coverage_badge = (
        f"<p style='font-family:Arial,sans-serif;font-size:12px;margin:2px 0 8px;color:{bucket_color};'>"
        f"📊 <b>{n_buckets} distinct macro-sector{'s' if n_buckets != 1 else ''}</b> "
        f"covered across {total} picks — {bucket_names}</p>"
    )

    # Distribution table
    rows = []
    for sec, count in counts:
        pct = count / total
        if pct >= SECTOR_CONC_CRIT:
            color = "#b00"
        elif pct >= SECTOR_CONC_WARN:
            color = "#a35f00"
        else:
            color = "#555"
        bar_px = int(pct * 240)  # scale to ~240px max
        bar = (
            f"<div style='background:{color};height:10px;width:{bar_px}px;"
            "display:inline-block;vertical-align:middle;border-radius:2px;'></div>"
        )
        rows.append(
            "<tr>"
            f"<td style='padding:4px 8px;color:{color};font-weight:bold;'>{sec}</td>"
            f"<td style='padding:4px 8px;text-align:right;'>{count}</td>"
            f"<td style='padding:4px 8px;text-align:right;color:{color};font-weight:bold;'>"
            f"{int(pct*100)}%</td>"
            f"<td style='padding:4px 8px;'>{bar}</td>"
            "</tr>"
        )
    return (
        "<h3 style='font-family:Arial,sans-serif;margin:18px 0 6px;'>"
        "Sector Concentration of Today's Picks</h3>"
        f"{banner}{coverage_badge}"
        "<table style='border-collapse:collapse;font-family:Arial,sans-serif;font-size:13px;'"
        " border='1' cellspacing='0' cellpadding='2'>"
        "<thead><tr style='background:#1f4e79;color:#fff;'>"
        "<th style='padding:4px 8px;text-align:left;'>Sector</th>"
        "<th style='padding:4px 8px;'>Picks</th>"
        "<th style='padding:4px 8px;'>Share</th>"
        "<th style='padding:4px 8px;text-align:left;'>Distribution</th>"
        f"</tr></thead><tbody>{''.join(rows)}</tbody></table>"
    )


def _fetch_yahoo_chart(ticker: str) -> dict | None:
    """Return {price, prev_close, change_pct, ts} from Yahoo's free chart endpoint.
    No auth/crumb required. None on error."""
    try:
        r = requests.get(
            YAHOO_CHART_URL.format(ticker=ticker),
            params={"interval": "1d", "range": "5d"},
            headers={"User-Agent": NSE_HEADERS["User-Agent"]},
            timeout=8,
        )
        r.raise_for_status()
        result = (r.json().get("chart") or {}).get("result") or []
        if not result:
            return None
        meta = result[0].get("meta") or {}
        price = meta.get("regularMarketPrice")
        prev = meta.get("chartPreviousClose") or meta.get("previousClose")
        ts = meta.get("regularMarketTime")
        if price is None or prev is None or prev == 0:
            return None
        return {
            "price": float(price),
            "prev_close": float(prev),
            "change_pct": (float(price) / float(prev) - 1) * 100,
            "ts": ts,
        }
    except Exception as e:
        print(f"[yahoo {ticker}] {e}")
        return None


def _fetch_overnight_proxies() -> list[dict]:
    """Fetch global indices / commodities / currency for the morning brief.
    Returns [{ticker, label, price, change_pct}, ...] in display order; missing
    tickers omitted silently."""
    out: list[dict] = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        futs = {ex.submit(_fetch_yahoo_chart, t): (t, lbl) for t, lbl in OVERNIGHT_PROXY_TICKERS}
        results: dict[str, dict] = {}
        for f in as_completed(futs):
            t, _ = futs[f]
            try:
                q = f.result()
                if q:
                    results[t] = q
            except Exception as e:
                print(f"[overnight] {t}: {e}")
    for t, lbl in OVERNIGHT_PROXY_TICKERS:
        q = results.get(t)
        if q:
            out.append({"ticker": t, "label": lbl, **q})
    return out


def _annotate_adr_moves(picks: list[dict]) -> int:
    """For picks whose NSE symbol has a known ADR, set p['adr_*'] fields in-place.
    Returns count of picks annotated."""
    targets = [(p, NSE_ADR_MAP[p["symbol"]]) for p in picks if p["symbol"] in NSE_ADR_MAP]
    if not targets:
        return 0
    quotes: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=min(5, len(targets))) as ex:
        futs = {ex.submit(_fetch_yahoo_chart, adr): adr for _, adr in targets}
        for f in as_completed(futs):
            adr = futs[f]
            try:
                q = f.result()
                if q:
                    quotes[adr] = q
            except Exception as e:
                print(f"[adr] {adr}: {e}")
    n = 0
    for p, adr in targets:
        q = quotes.get(adr)
        if not q:
            continue
        p["adr_ticker"] = adr
        p["adr_price"] = round(q["price"], 2)
        p["adr_change_pct"] = round(q["change_pct"], 2)
        n += 1
    return n


def _overnight_proxies_html(proxies: list[dict]) -> str:
    """Compact panel: global signals that closed/moved while NSE was shut."""
    if not proxies:
        return ""
    cells = []
    for p in proxies:
        chg = p["change_pct"]
        color = "#070" if chg > 0.05 else "#b00" if chg < -0.05 else "#555"
        arrow = "▲" if chg > 0.05 else "▼" if chg < -0.05 else "■"
        cells.append(
            "<td style='padding:6px 12px;border-right:1px solid #e0e0e0;'>"
            f"<div style='font-size:11px;color:#666;'>{p['label']}</div>"
            f"<div style='font-size:14px;font-weight:bold;color:#222;'>{p['price']:,.2f}</div>"
            f"<div style='font-size:12px;color:{color};font-weight:bold;'>{arrow} {chg:+.2f}%</div>"
            "</td>"
        )
    # Strip the trailing border on the final cell
    if cells:
        cells[-1] = cells[-1].replace("border-right:1px solid #e0e0e0;", "")
    return (
        "<div style='font-family:Arial,sans-serif;border:1px solid #ddd;margin:8px 0 14px;"
        "background:#fafbff;'>"
        "<div style='padding:6px 12px;background:#1f4e79;color:#fff;font-size:13px;font-weight:bold;'>"
        "Overnight Proxies — global moves while NSE was closed</div>"
        "<table style='border-collapse:collapse;width:100%;'><tbody><tr>"
        f"{''.join(cells)}"
        "</tr></tbody></table>"
        "</div>"
    )


def _load_latest_picks_doc():
    """Return the most recent daily_picks doc, or None."""
    docs = (
        db.collection("daily_picks")
        .order_by("date", direction=firestore.Query.DESCENDING)
        .limit(1)
        .stream()
    )
    return next(iter(docs), None)


def _refresh_news_for_picks(picks: list[dict]) -> None:
    """Mutate each pick in-place with fresh news + weighted sentiment.
    Used by the morning brief — same provider chain as the evening run."""
    if not picks:
        return
    symbols = [p["symbol"] for p in picks]
    news_map = _fetch_news_marketaux(symbols)
    missing = [s for s in symbols if s not in news_map]
    if missing:
        print(f"[morning] {len(missing)} symbols Marketaux missed, trying Google: {missing}")
        news_map.update(_fetch_news_google(missing))
    for p in picks:
        # Wipe stale fields from yesterday's snapshot
        p.pop("news", None); p.pop("news_all", None)
        p.pop("news_sentiment_avg", None); p.pop("news_count", None)
        articles = news_map.get(p["symbol"], [])
        if not articles:
            continue
        p["news"] = articles[0]
        p["news_all"] = articles[:3]
        weighted_sum, total_weight = 0.0, 0.0
        for a in articles:
            s = a.get("sentiment")
            if s is None:
                continue
            w = a.get("weight", SOURCE_WEIGHT_DEFAULT)
            weighted_sum += s * w
            total_weight += w
        if total_weight > 0:
            p["news_sentiment_avg"] = round(weighted_sum / total_weight, 3)
            p["news_count"] = len(articles)


app = Flask(__name__)


@app.route("/morning", methods=["GET", "POST"])
def morning_brief(_unused: str = ""):
    """Lighter 8:30 AM email: yesterday's picks + refreshed news/sentiment + macro recap.
    No new scan, no bhavcopy fetch — fast and cheap."""
    try:
        now = datetime.now(IST)
        doc = _load_latest_picks_doc()
        if doc is None:
            send_email(
                "<html><body><p>No prior picks found.</p></body></html>",
                subject=f"NSE Morning Brief - {now:%Y-%m-%d} (no data)",
            )
            return f"No prior picks; empty brief sent at {now:%Y-%m-%d %H:%M %Z}"

        data = doc.to_dict()
        prior_date = data.get("date", "?")
        prior_picks = data.get("picks", []) or []
        regime = data.get("regime") or {}

        if not prior_picks:
            send_email(
                f"<html><body><p>No picks recorded on {prior_date}.</p></body></html>",
                subject=f"NSE Morning Brief - {now:%Y-%m-%d} (empty)",
            )
            return f"No picks on {prior_date}; empty brief sent."

        # Refresh news/sentiment for these picks (does not modify Firestore)
        _refresh_news_for_picks(prior_picks)

        # Overnight proxies + per-pick ADR moves (only meaningful pre-open)
        proxies = _fetch_overnight_proxies()
        adr_count = _annotate_adr_moves(prior_picks)
        print(f"[morning] overnight proxies: {len(proxies)}; ADR annotated: {adr_count}")

        # Load closes only — for review-vs-current comparison.
        universe = load_universe()
        closes, turns, macro = load_history(universe)
        morning_potentials = _build_morning_positive_potentials(closes, turns)

        review_html = review_last_picks(closes, macro)
        macro_html = _macro_dashboard_html(regime, len(prior_picks)) if regime else ""
        overnight_html = _overnight_proxies_html(proxies)
        synth = _gemini_morning_synthesis(proxies, prior_picks, regime)
        synth_html = _morning_synthesis_html(synth)
        picks_html = _picks_table_html(prior_picks, include_news_columns=True)
        morning_potentials_html = _morning_potentials_table_html(morning_potentials)
        sector_memberships = _fetch_sector_memberships()
        conc_html = _sector_concentration_html(prior_picks, sector_memberships)

        report_html = (
            "<html><body style='font-family:Arial,sans-serif;'>"
            f"<h2 style='margin:0 0 4px;'>NSE Morning Brief — {now:%Y-%m-%d %H:%M %Z}</h2>"
            f"<p style='color:#555;font-size:13px;margin:0 0 12px;'>"
            f"Picks from <b>{prior_date}</b> with overnight news + sentiment refresh "
            f"(no new scan — today's bhavcopy publishes after market close)</p>"
            f"{synth_html}"
            f"{macro_html}"
            f"{overnight_html}"
            "<h3 style='margin:18px 0 6px;'>Yesterday's Picks — current state</h3>"
            f"{picks_html}"
            f"{conc_html}"
            f"{morning_potentials_html}"
            f"{review_html}"
            f"{_filters_footer_html()}"
            "</body></html>"
        )
        send_email(report_html, subject=f"NSE Morning Brief - {now:%Y-%m-%d}")
        return f"Morning brief sent at {now:%Y-%m-%d %H:%M %Z}"

    except Exception as e:
        return f"Error: {e}", 500


EVENING_SWITCH_HOUR = 16  # 4 PM IST: before this = morning brief; at/after = full scan


@app.route("/", methods=["GET", "POST"])
@app.route("/<path:_unused>", methods=["GET", "POST"])
def hello_http(_unused: str = ""):
    """Auto-dispatch: morning brief before 4 PM IST, full evening scan after.
    A single Cloud Scheduler job at cron `30 8,19 * * 1-5` covers both windows.
    Manual override: `?mode=morning` or `?mode=evening`."""
    request = flask_request  # kept for compatibility with old call signature
    now = datetime.now(IST)

    # Manual override via query string (for testing)
    mode = (request.args.get("mode") or "").lower().strip()
    if mode == "morning":
        return morning_brief()
    if mode != "evening" and now.hour < EVENING_SWITCH_HOUR:
        # Time-based dispatch: today's bhavcopy isn't published yet, so do the lighter brief
        return morning_brief()

    try:
        scan = run_scan()
        store_scan(scan)
        review_html = review_last_picks(scan["closes"], scan.get("macro"))

        macro_html  = _macro_dashboard_html(scan["regime"], scan.get("n_published", TOP_N))
        sector_html = _sector_table_html(scan.get("sectors", []))

        bf = scan["backfill"]
        backfill_html = (
            "<p style='font-family:Arial,sans-serif;font-size:12px;color:#777;margin:4px 0 12px;'>"
            f"History store: {bf['existing']} existing days; this run added {bf['fetched']} "
            f"(skipped {bf['skipped_404']} non-trading, {bf['errors']} errors)"
            "</p>"
        )

        sector_memberships = scan.get("sector_memberships") or _fetch_sector_memberships()
        conc_html = _sector_concentration_html(scan["picks"], sector_memberships)

        report_html = (
            "<html><body style='font-family:Arial,sans-serif;'>"
            f"<h2 style='margin:0 0 12px;'>NSE Swing Report — {now:%Y-%m-%d %H:%M %Z}</h2>"
            f"{macro_html}"
            f"{_weak_market_banner_html(scan['funnel'])}"
            "<h3 style='margin:18px 0 6px;'>Today's Top Picks "
            "(9/20 EMA momentum · 1W–1M swing · z-ranked)</h3>"
            f"{_picks_table_html(scan['picks'])}"
            f"{_funnel_html(scan['funnel'], scan['candidates_total'], scan.get('filtered_total', scan['candidates_total']))}"
            f"{conc_html}"
            f"{_news_section_html(scan['picks'])}"
            f"{sector_html}"
            f"{backfill_html}"
            f"{review_html}"
            f"{_filters_footer_html()}"
            "</body></html>"
        )

        send_email(report_html)
        return f"Report sent successfully at {now:%Y-%m-%d %H:%M %Z}"

    except Exception as e:
        return f"Error: {e}", 500


if __name__ == "__main__":
    # Local dev only; Cloud Run uses gunicorn (via Procfile or buildpack).
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port)
