# -*- coding: utf-8 -*-
"""
Iran Bourse RSI Bullish-Divergence Screener  (VS Code: just press F5)
pip install pytse-client pandas numpy openpyxl jdatetime plotly tenacity
Output: output/report_YYYY-MM-DD.html (opens automatically in browser)
Storage: SQLite (data_cache/bourse.db) - قیمت‌ها و کش اسکن افزایشی.
هر اجرا فقط نمادهای تغییرکرده را دانلود/اسکن می‌کند؛ بقیه از کش خوانده می‌شوند.
--refresh = دانلود اجباری | --force-scan = اسکن اجباری | --no-download = فقط اسکن از دیتابیس
"""
import argparse, json, os, sys, time, sqlite3, subprocess, webbrowser, html as htmllib, datetime as dt, threading, hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed
import numpy as np
import pandas as pd

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# ============================ CONFIG ============================
CFG = {
    "data_dir": os.environ.get("BOURSE_DATA_DIR") or os.path.join(BASE_DIR, "data_cache"),
    "out_dir": os.path.join(BASE_DIR, "output"),
    "db_name": "bourse.db",
    "adjust_check_rows": 20,         # برای تشخیص تعدیل قیمت: چند کندل آخرِ ذخیره‌شده با دیتای جدید مقایسه شود
    # --- کش ---
    "recheck_hours": 3,
    "dead_recheck_days": 7,
    "symbols_cache_hours": 24,
    "market_close_hour": 13,
    "max_stale_days": 7,
    "run_backtest": False,
    "open_browser": not (
        os.environ.get("GITHUB_ACTIONS")
        or os.environ.get("BOURSE_NO_BROWSER", "").strip().lower() in ("1", "true", "yes")
    ),
    "adjust_prices": True,
    "price_col_candidates": ["close"],
    "rsi_len": {"D": 21, "W": 12},
    "rsi_level": 30.0,              # هر دو کف RSI باید زیر این عدد باشند
    "pivot_left": {"D": 3, "W": 3},
    "pivot_right": {"D": 2, "W": 2},
    "confirm_window": {"D": 5, "W": 3},
    "min_gap": {"D": 5, "W": 4},
    "max_gap": {"D": 60, "W": 30},
    "recent_bars": {"D": 6, "W": 4},
    "min_bars": {"D": 120, "W": 50},
    "min_avg_value": 2e9,
    "exclude_rights": True,
    "workers": 20,
    "analyze_workers": 10,
    "incremental_scan": True,       # فقط نمادهایی که دیتاشان عوض شده دوباره اسکن می‌شوند
    "chart_bars_before": {"D": 40, "W": 25},
    # --- چشم‌انداز انتظار (از آمار تاریخی ۵ ساله، اختیاری) ---
    "show_expectancy": True,
    "expectancy_json": "report_backtest_5y.json",  # اگر نباشد از پیش‌فرض داخلی استفاده می‌شود
    # --- موارد مشکوک ---
    "suspect_enabled": True,
    "suspect_rsi_max": 35.0,
    "suspect_charts": True,
    "suspect_max_charts": 40,
    # --- بررسی دستی (همه نمادهای با RSI زیر آستانه) ---
    "manual_enabled": True,
    # backtest
    "tp1": 0.15, "tp2": 0.20,
    "tp1_share": 0.5,
    "sl": 0.10,
    "bt_max_hold": {"D": 60, "W": 26},
    "bt_round_trip_cost": 0.006,
}
# =================================================================

GITHUB_REPO = os.environ.get("GITHUB_REPOSITORY") or "armwn/bourse-rsi-screener"
GITHUB_WORKFLOW = "update-report.yml"

def log(*a): print(*a, flush=True)

def _pc(): return CFG["price_col_candidates"][0]

_DB_LOCK = threading.Lock()
_TLS = threading.local()

def _cfg_fingerprint():
    """اگر پارامترهای اسکن عوض شود، کش آنالیز باطل می‌شود."""
    keys = ("rsi_len", "rsi_level", "pivot_left", "pivot_right", "confirm_window", "min_gap", "max_gap",
            "recent_bars", "min_bars", "min_avg_value", "suspect_enabled", "suspect_rsi_max",
            "manual_enabled", "run_backtest", "tp1", "tp2", "tp1_share", "sl", "bt_max_hold",
            "bt_round_trip_cost", "price_col_candidates", "adjust_prices")
    blob = json.dumps({k: CFG[k] for k in keys}, sort_keys=True, ensure_ascii=False)
    return hashlib.md5(blob.encode("utf-8")).hexdigest()

# ----------------------- JSON helpers (فقط لیست نمادها + مهاجرت) -----------------------
def _json_load(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f: return json.load(f)
    except Exception:
        return default

def _json_save(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f: json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)

def _symbols_path(): return os.path.join(CFG["data_dir"], "_symbols.json")

# ----------------------- SQLite store ----------------------------
_CONNS = {}

def _db_path(): return os.path.join(CFG["data_dir"], CFG["db_name"])

def _csv_path(sym):
    safe = "".join(c for c in sym if c not in '\\/:*?"<>|').strip()
    return os.path.join(CFG["data_dir"], f"{safe}.csv")

def _df_rows(sym, df):
    dates = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d").tolist()
    cols = []
    for c in ("open", "high", "low", "close", "volume", "value"):
        cols.append(pd.to_numeric(df[c], errors="coerce").astype(float).tolist() if c in df.columns else [None] * len(df))
    return list(zip([sym] * len(df), dates, *cols))

_INSERT_PRICE = "INSERT OR REPLACE INTO prices (symbol,date,open,high,low,close,volume,value) VALUES (?,?,?,?,?,?,?,?)"

def _conn():
    path = _db_path()
    c = _CONNS.get(path)
    if c is not None: return c
    os.makedirs(os.path.dirname(path), exist_ok=True)
    c = sqlite3.connect(path, timeout=60, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA temp_store=MEMORY")
    c.execute("PRAGMA cache_size=-65536")
    c.execute("CREATE TABLE IF NOT EXISTS prices (symbol TEXT NOT NULL, date TEXT NOT NULL, open REAL, high REAL, low REAL, "
              "close REAL, volume REAL, value REAL, PRIMARY KEY (symbol, date)) WITHOUT ROWID")
    c.execute("CREATE TABLE IF NOT EXISTS meta (symbol TEXT PRIMARY KEY, last TEXT, checked REAL, dead INTEGER, pc TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS scan_cache (symbol TEXT PRIMARY KEY, data_last TEXT, cfg_hash TEXT, "
              "analyzed_at REAL, skip TEXT, payload TEXT)")
    c.commit()
    _CONNS[path] = c
    _migrate_csv(c)
    return c

def _migrate_csv(c):
    """یک‌بار: CSV های قدیمی data_cache (+ _index.json) را وارد دیتابیس می‌کند. CSV ها پاک نمی‌شوند."""
    if c.execute("SELECT 1 FROM prices LIMIT 1").fetchone():
        return
    dd = CFG["data_dir"]
    files = [f for f in os.listdir(dd) if f.endswith(".csv") and not f.startswith("_")]
    if not files:
        return
    idx_old = _json_load(os.path.join(dd, "_index.json"), {})
    log(f"[db] migrating {len(files)} CSV files into SQLite (one-time)...")
    n = 0
    for f in files:
        sym = os.path.splitext(f)[0]
        p = os.path.join(dd, f)
        try:
            df = pd.read_csv(p, parse_dates=["date"])
        except Exception:
            continue
        if df.empty:
            continue
        with c:
            c.executemany(_INSERT_PRICE, _df_rows(sym, df))
            old = idx_old.get(sym, {})
            c.execute("INSERT OR REPLACE INTO meta (symbol,last,checked,dead,pc) VALUES (?,?,?,?,?)",
                      (sym, str(pd.Timestamp(df["date"].iloc[-1]).date()), float(old.get("checked", os.path.getmtime(p))),
                       int(bool(old.get("dead"))), old.get("pc")))
        n += 1
    log(f"[db] migrated {n} symbols. (CSV files are kept; you can delete data_cache/*.csv later.)")

def _load_index():
    c = _conn()
    return {r[0]: {"last": r[1], "checked": r[2] or 0, "dead": bool(r[3]), "pc": r[4]}
            for r in c.execute("SELECT symbol,last,checked,dead,pc FROM meta")}

def _save_index(idx):
    c = _conn()
    with c:
        c.executemany("INSERT OR REPLACE INTO meta (symbol,last,checked,dead,pc) VALUES (?,?,?,?,?)",
                      [(s, e.get("last"), float(e.get("checked", 0)), int(bool(e.get("dead"))), e.get("pc")) for s, e in idx.items()])

def store_symbol(sym, df):
    """
    ذخیره‌ی دیتای یک نماد. اگر دیتای قبلی هست: فقط کندل‌های جدید (و آخرین کندل ذخیره‌شده) افزوده می‌شود.
    اگر کلوزهای قبلی با دیتای جدید نخوانند (تعدیل قیمت/افزایش سرمایه)، کل تاریخچه‌ی آن نماد جایگزین می‌شود.
    خروجی: ("new" | "appended" | "replaced", تعداد ردیف نوشته‌شده)
    """
    with _DB_LOCK:
        c = _conn()
        df = df.copy()
        df["date"] = pd.to_datetime(df["date"])
        ds = df["date"].dt.strftime("%Y-%m-%d")
        old_last = c.execute("SELECT MAX(date) FROM prices WHERE symbol=?", (sym,)).fetchone()[0]
        mode, sub = "new", df
        if old_last is not None:
            old = pd.read_sql_query("SELECT date, close FROM prices WHERE symbol=? ORDER BY date DESC LIMIT ?", c,
                                    params=(sym, CFG["adjust_check_rows"]))
            new = pd.DataFrame({"date": ds.values, "close": pd.to_numeric(df["close"], errors="coerce").values})
            m = old.merge(new, on="date", suffixes=("_o", "_n"))
            m = m[m["date"] < old_last]
            # اگر تاریخ مشترک برای مقایسه نبود، فرض کن تعدیل نشده (قبلاً اشتباه به replaced می‌رفت)
            if m.empty:
                changed = False
            else:
                changed = bool((np.abs(m["close_o"] - m["close_n"]) > 1e-6 * m["close_o"].abs()).any())
            if changed:
                mode = "replaced"
            else:
                mode, sub = "appended", df[ds.values >= old_last]
        with c:
            if mode == "replaced":
                c.execute("DELETE FROM prices WHERE symbol=?", (sym,))
            if len(sub):
                c.executemany(_INSERT_PRICE, _df_rows(sym, sub))
        return mode, len(sub)

def _read_conn():
    """اتصال فقط‌خواندنی جدا برای هر thread (اسکن موازی)."""
    c = getattr(_TLS, "rconn", None)
    if c is not None:
        return c
    _conn()  # مطمئن شو DB و جدول‌ها آماده‌اند
    path = _db_path().replace("\\", "/")
    uri = f"file:{path}?mode=ro"
    c = sqlite3.connect(uri, uri=True, timeout=60)
    c.execute("PRAGMA temp_store=MEMORY")
    _TLS.rconn = c
    return c

def load_cached(sym):
    c = _read_conn()
    df = pd.read_sql_query("SELECT date, open, high, low, close, volume, value FROM prices WHERE symbol=? ORDER BY date",
                           c, params=(sym,), parse_dates=["date"])
    return df if len(df) else None

def list_cached_symbols():
    c = _conn()
    return [r[0] for r in c.execute("SELECT symbol FROM meta WHERE last IS NOT NULL ORDER BY symbol")]

def symbol_last_dates(symbols=None):
    c = _conn()
    if symbols is None:
        return {r[0]: r[1] for r in c.execute("SELECT symbol, MAX(date) FROM prices GROUP BY symbol")}
    out = {}
    for i in range(0, len(symbols), 400):
        chunk = symbols[i:i + 400]
        q = ",".join("?" * len(chunk))
        for r in c.execute(f"SELECT symbol, MAX(date) FROM prices WHERE symbol IN ({q}) GROUP BY symbol", chunk):
            out[r[0]] = r[1]
    return out

def market_last_date():
    """آخرین تاریخی که واقعاً در دیتابیس برای کل بازار موجود است (نه تقویم سیستم)."""
    c = _conn()
    r = c.execute("SELECT MAX(date) FROM prices").fetchone()[0]
    if r:
        return dt.date.fromisoformat(r)
    return expected_last_trading_day()

def db_summary():
    c = _conn()
    n_sym = c.execute("SELECT COUNT(*) FROM meta WHERE last IS NOT NULL").fetchone()[0]
    n_rows = c.execute("SELECT COUNT(*) FROM prices").fetchone()[0]
    size = os.path.getsize(_db_path()) / 1e6 if os.path.exists(_db_path()) else 0
    return n_sym, n_rows, size

TRADING_WEEKDAYS = {5, 6, 0, 1, 2}   # شنبه تا چهارشنبه (Python: Mon=0)

def expected_last_trading_day(now=None):
    now = now or dt.datetime.now()
    d = now.date()
    if not (d.weekday() in TRADING_WEEKDAYS and now.hour >= CFG["market_close_hour"]):
        d -= dt.timedelta(days=1)
    while d.weekday() not in TRADING_WEEKDAYS:
        d -= dt.timedelta(days=1)
    return d

def _scan_cache_load_many(symbols):
    if not symbols:
        return {}
    c = _conn()
    out = {}
    for i in range(0, len(symbols), 400):
        chunk = symbols[i:i + 400]
        q = ",".join("?" * len(chunk))
        for sym, data_last, cfg_hash, skip, payload in c.execute(
                f"SELECT symbol, data_last, cfg_hash, skip, payload FROM scan_cache WHERE symbol IN ({q})", chunk):
            try:
                out[sym] = {"data_last": data_last, "cfg_hash": cfg_hash, "skip": skip,
                            "payload": json.loads(payload) if payload else {}}
            except Exception:
                continue
    return out

def _scan_cache_save_many(items):
    """items: list of (symbol, data_last, cfg_hash, skip, payload_dict)"""
    if not items:
        return
    rows = [(s, dl, ch, time.time(), sk, json.dumps(p, ensure_ascii=False, default=str)) for s, dl, ch, sk, p in items]
    with _DB_LOCK:
        c = _conn()
        with c:
            c.executemany("INSERT OR REPLACE INTO scan_cache (symbol, data_last, cfg_hash, analyzed_at, skip, payload) "
                          "VALUES (?,?,?,?,?,?)", rows)

def _trade_to_json(t):
    out = dict(t)
    for k, v in list(out.items()):
        if isinstance(v, (dt.date, dt.datetime, pd.Timestamp)):
            out[k] = str(pd.Timestamp(v).date())
        elif isinstance(v, (np.floating,)):
            out[k] = float(v) if np.isfinite(v) else None
        elif isinstance(v, (np.integer,)):
            out[k] = int(v)
    return out

def _g_to_json(g):
    out = {}
    for k, v in g.items():
        if isinstance(v, (pd.Timestamp, dt.datetime, dt.date)):
            out[k] = str(pd.Timestamp(v).date())
        elif isinstance(v, (np.floating, float)):
            out[k] = float(v)
        elif isinstance(v, (np.integer, int)):
            out[k] = int(v)
        else:
            out[k] = v
    return out

# ----------------------- Data layer ------------------------------
def get_symbol_list():
    cache = _json_load(_symbols_path(), {})
    fresh = cache.get("symbols") and (time.time() - cache.get("time", 0)) < CFG["symbols_cache_hours"] * 3600
    if fresh:
        syms = cache["symbols"]
    else:
        try:
            import pytse_client as tse
            syms = list(dict.fromkeys(tse.all_symbols()))
            _json_save(_symbols_path(), {"time": time.time(), "symbols": syms})
        except Exception as e:
            if cache.get("symbols"):
                log(f"[data] symbol list download failed ({e}); using cached list")
                syms = cache["symbols"]
            else:
                raise
    if CFG["exclude_rights"]:
        syms = [s for s in syms if not (len(s) > 2 and s.endswith("ح"))]
    return syms

def _normalize(df):
    df = df.copy()
    if "date" not in [str(c).lower() for c in df.columns]:
        df = df.reset_index()
    df.columns = [str(c).strip().lower() for c in df.columns]
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    px = next((c for c in CFG["price_col_candidates"] if c in df.columns), None)
    if px is None:
        raise ValueError(f"no price column in {list(df.columns)}")
    out = pd.DataFrame({"date": df["date"]})
    out["close"] = pd.to_numeric(df[px], errors="coerce")
    for c in ("open", "high", "low"):
        out[c] = pd.to_numeric(df[c], errors="coerce") if c in df.columns else out["close"]
    out["volume"] = pd.to_numeric(df["volume"], errors="coerce") if "volume" in df.columns else np.nan
    out["value"] = pd.to_numeric(df["value"], errors="coerce") if "value" in df.columns else np.nan
    out = out.dropna(subset=["date", "close"])
    out = out[out["close"] > 0]
    if out["volume"].notna().any():
        out = out[out["volume"].fillna(0) > 0]
    out["open"] = out["open"].fillna(out["close"])
    out["high"] = out[["high", "open", "close"]].max(axis=1)
    out["low"] = out[["low", "open", "close"]].min(axis=1)
    return out.drop_duplicates("date").sort_values("date").reset_index(drop=True)

_HTTP = threading.local()

def _http_session():
    s = getattr(_HTTP, "session", None)
    if s is None:
        import requests
        from requests.adapters import HTTPAdapter
        s = requests.Session()
        s.headers["User-Agent"] = "Mozilla/5.0"
        adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32, max_retries=0)
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        _HTTP.session = s
    return s

def _fa_symbol(text):
    return str(text or "").replace("ك", "ک").replace("ي", "ی").replace("\u200c", "").strip()

def _download_history_df(sym):
    """دانلود مستقیم تاریخچه؛ بدون ThreadPool تو در تو و session جدید برای هر نماد."""
    from io import StringIO
    from pytse_client import symbols_data, translations, tse_settings
    from pytse_client.download import _adjust_data_frame, adjust_price, _handle_ticker_index

    index = _handle_ticker_index(sym)
    if index is None:
        raise ValueError(f"cannot find symbol: {sym}")
    indexes = [index] + list(symbols_data.get_ticker_old_index(sym) or [])
    session = _http_session()
    frames = []
    for ticker_index in indexes:
        url = tse_settings.TSE_TICKER_EXPORT_DATA_ADDRESS.format(ticker_index)
        resp = session.get(url, timeout=(4, 12))
        resp.raise_for_status()
        raw = pd.read_csv(StringIO(resp.text))
        if raw is None or raw.empty:
            continue
        raw = raw.iloc[::-1].reset_index(drop=True)
        raw = raw.rename(columns=translations.HISTORY_FIELD_MAPPINGS)
        drop_cols = [c for c in ("<PER>", "<TICKER>") if c in raw.columns]
        if drop_cols:
            raw = raw.drop(columns=drop_cols)
        _adjust_data_frame(raw, False)
        frames.append(raw)
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True, sort=False).sort_values("date").reset_index(drop=True)
    if CFG["adjust_prices"]:
        df = adjust_price(df)
    return df

def download_symbol(sym, fetcher=None):
    if fetcher is None:
        return _normalize(_download_history_df(sym))
    res = fetcher(sym)
    df = res[sym] if isinstance(res, dict) else res
    return _normalize(df)

def previous_trading_day(day):
    d = day - dt.timedelta(days=1)
    while d.weekday() not in TRADING_WEEKDAYS:
        d -= dt.timedelta(days=1)
    return d

def _closes_match(a, b):
    try:
        a, b = float(a), float(b)
    except Exception:
        return False
    if not (np.isfinite(a) and np.isfinite(b)) or a <= 0 or b <= 0:
        return False
    return abs(a - b) <= max(1.0, 0.002 * abs(a))

def fetch_market_snapshot():
    """یک درخواست برای قیمت روز همه نمادها + تاریخ آخرین روز معاملاتی."""
    from pytse_client.ticker_statisticals.utils import get_keys_of_market_watch
    session = _http_session()
    market_day = None
    try:
        deven = session.get("http://service.tsetmc.com/tsev2/data/TseClient2.aspx?t=LastPossibleDeven", timeout=(4, 8))
        deven.raise_for_status()
        raw = "".join(ch for ch in deven.text if ch.isdigit())
        if len(raw) >= 8:
            market_day = dt.datetime.strptime(raw[:8], "%Y%m%d").date()
    except Exception as e:
        log(f"[data] last market day lookup failed ({e})")
    resp = session.get("http://old.tsetmc.com/tsev2/data/MarketWatchInit.aspx?h=0&r=0", timeout=(4, 12))
    resp.raise_for_status()
    parts = resp.text.split("@")
    blob = parts[2] if len(parts) > 2 else ""
    keys = get_keys_of_market_watch()
    out = {}
    for item in blob.split(";"):
        if not item:
            continue
        vals = item.split(",")
        row = dict(zip(keys, vals))
        sym = _fa_symbol(row.get("symbol"))
        if not sym:
            continue
        out[sym] = row
    if market_day is None:
        market_day = expected_last_trading_day()
    return market_day, out

def symbol_last_closes(symbols=None):
    c = _conn()
    q = ("SELECT p.symbol, p.date, p.close FROM prices p "
         "JOIN (SELECT symbol, MAX(date) AS date FROM prices GROUP BY symbol) t "
         "ON p.symbol=t.symbol AND p.date=t.date")
    rows = c.execute(q).fetchall()
    out = {r[0]: (r[1], r[2]) for r in rows}
    if symbols is None:
        return out
    return {s: out[s] for s in symbols if s in out}

def _bulk_today_bar(row, market_day):
    try:
        close = float(row.get("last_price") or 0)
        high = float(row.get("max_price") or 0)
        low = float(row.get("min_price") or 0)
        open_ = float(row.get("open_price") or 0)
        volume = float(row.get("volume_of_trans") or 0)
        value = float(row.get("value_of_trans") or 0)
    except Exception:
        return None
    if close <= 0 or volume <= 0:
        return None
    if open_ <= 0:
        open_ = close
    if high <= 0:
        high = max(open_, close)
    if low <= 0:
        low = min(open_, close)
    return pd.DataFrame([{
        "date": pd.Timestamp(market_day),
        "open": open_, "high": max(high, open_, close), "low": min(low, open_, close),
        "close": close, "volume": volume, "value": value,
    }])

def _entry_from_db(sym):
    c = _conn()
    last = c.execute("SELECT MAX(date) FROM prices WHERE symbol=?", (sym,)).fetchone()[0]
    return {"last": last, "checked": 0, "dead": False, "pc": None} if last else None

def decide(sym, idx, expected, now_ts, market_last, refresh=False):
    """'download' | 'fresh' | 'dead'
    stale/dead نسبت به آخرین روز موجود در کل بازار سنجیده می‌شود، نه نسبت به تقویم سیستم.
    """
    if refresh: return "download"
    e = idx.get(sym)
    if e is None:
        e = _entry_from_db(sym)
        if e: idx[sym] = e
    if e is None: return "download"
    age = now_ts - e.get("checked", 0)
    if not e.get("last"):
        return "dead" if age < CFG["dead_recheck_days"] * 86400 else "download"
    last = dt.date.fromisoformat(e["last"])
    # نماد فقط وقتی delisted است که بازار جلو رفته ولی این نماد خیلی عقب مانده
    behind = (market_last - last).days
    if behind > CFG["max_stale_days"]:
        e["dead"] = True
        return "dead" if age < CFG["dead_recheck_days"] * 86400 else "download"
    if e.get("dead") and behind <= CFG["max_stale_days"]:
        e["dead"] = False  # ترمیم فلگ اشتباه قبلی
    if e.get("pc") != _pc(): return "download"
    if last >= expected:
        return "fresh"
    # عقب‌تر از روز معاملاتی مورد انتظار: فقط بعد از recheck دوباره دانلود
    # اگر کل بازار روی همین تاریخ گیر کرده (لگ API)، بازه را بلندتر بگیر تا هر بار همه نمادها دانلود نشوند
    age_limit = CFG["recheck_hours"] * 3600
    if last >= market_last and market_last < expected:
        age_limit = max(age_limit, 12 * 3600)
    return "download" if age > age_limit else "fresh"

def update_data(symbols, refresh=False, fetcher=None):
    os.makedirs(CFG["data_dir"], exist_ok=True)
    idx = _load_index()
    expected = expected_last_trading_day()
    mlast = market_last_date()
    now_ts = time.time()
    # ترمیم فلگ dead اشتباه (قبلاً با تقویم سیستم همه dead شده بودند)
    repaired = 0
    for e in idx.values():
        if e.get("dead") and e.get("last"):
            if (mlast - dt.date.fromisoformat(e["last"])).days <= CFG["max_stale_days"]:
                e["dead"] = False
                repaired += 1
    if repaired:
        log(f"[data] repaired dead flags: {repaired}")
        _save_index(idx)

    todo, n_fresh, n_dead = [], 0, 0
    for s in symbols:
        r = decide(s, idx, expected, now_ts, mlast, refresh)
        if r == "download": todo.append(s)
        elif r == "fresh": n_fresh += 1
        else: n_dead += 1

    # مسیر سریع روزانه: یک دیده‌بان بازار برای همه نمادهایی که فقط یک روز عقب هستند.
    if todo and not refresh and fetcher is None:
        try:
            market_day, snap = fetch_market_snapshot()
            prev_day = previous_trading_day(market_day)
            lasts = symbol_last_closes(todo)
            remain, appended = [], 0
            for s in todo:
                last = lasts.get(s)
                row = snap.get(_fa_symbol(s))
                bar = _bulk_today_bar(row, market_day) if row else None
                if (last and last[0] == str(prev_day) and bar is not None
                        and _closes_match(last[1], row.get("yesterday_price"))):
                    store_symbol(s, bar)
                    idx[s] = {"last": str(market_day), "checked": time.time(), "dead": False, "pc": _pc()}
                    appended += 1
                elif last and last[0] == str(market_day):
                    idx[s] = {"last": last[0], "checked": time.time(), "dead": False, "pc": _pc()}
                else:
                    remain.append(s)
            if appended:
                _save_index(idx)
                mlast = market_last_date()
                n_fresh += appended
                log(f"[data] bulk append: {appended} | market day: {market_day} | remaining full downloads: {len(remain)}")
            todo = remain
        except Exception as e:
            msg = str(e)
            log(f"[data] bulk market watch failed ({e})")
            if any(x in msg for x in ("ConnectTimeout", "Connection", "timed out", "Max retries", "NameResolution")):
                log("[data] TSETMC unreachable; keeping local database and skipping downloads")
                todo = []
            else:
                log("[data] falling back to per-symbol download")

    # اگر بازار در DB از تقویم عقب است، اول چند نماد نقدشونده را تست کن؛
    # اگر API هنوز روز جدید ندارد، از دانلود مجدد همه نمادها صرف‌نظر کن.
    if todo and not refresh and mlast < expected and len(todo) > 30:
        probe = [s for s in ("فولاد", "خودرو", "شپنا", "وبملت", "فخوز", "کگل", "تاپیکو", "شبندر") if s in todo]
        if len(probe) < 3:
            probe = todo[:8]
        log(f"[data] probing {len(probe)} symbols for newer market day (DB last {mlast} < expected {expected})...")
        probed_ok, newer = set(), False
        for s in probe:
            try:
                d = download_symbol(s, fetcher)
            except Exception:
                continue
            if not len(d):
                continue
            last = d["date"].iloc[-1].date()
            store_symbol(s, d)
            idx[s] = {"last": str(last), "checked": time.time(), "dead": False, "pc": _pc()}
            probed_ok.add(s)
            if last > mlast:
                newer = True
                mlast = last
                log(f"[data] newer day found via {s}: {last}")
                break
        if not newer:
            log(f"[data] no newer day from API (still {mlast}); skipping bulk re-download of {len(todo)} symbols")
            touched = 0
            for s in todo:
                e = idx.get(s) or {}
                if e.get("last") and dt.date.fromisoformat(e["last"]) >= mlast:
                    e["checked"] = time.time()
                    e["dead"] = False
                    idx[s] = e
                    touched += 1
            _save_index(idx)
            todo = [s for s in todo if not (idx.get(s, {}).get("last") and
                    dt.date.fromisoformat(idx[s]["last"]) >= mlast)]
            n_fresh += touched
            log(f"[data] touched checked for {touched} symbols at market tip; remaining downloads: {len(todo)}")
        else:
            todo = [s for s in todo if s not in probed_ok]
            _save_index(idx)

    log(f"[data] {len(symbols)} symbols | download: {len(todo)} | up-to-date (db): {n_fresh} | "
        f"stopped/delisted (skipped): {n_dead} | expected: {expected} | market DB last: {mlast}")

    def job(s):
        for attempt in range(2):
            try:
                d = download_symbol(s, fetcher)
                if len(d):
                    return s, "ok", str(d["date"].iloc[-1].date()), d
                return s, "empty", None, None
            except Exception as e:
                msg = str(e)
                if any(x in msg for x in ("ConnectTimeout", "timed out", "Max retries", "NameResolution")):
                    return s, "fail", None, None
                time.sleep(0.4 + attempt)
        return s, "fail", None, None

    counts = {"new": 0, "appended": 0, "replaced": 0}

    def record(res):
        s, st, last, d = res
        if st == "ok":
            mode, _ = store_symbol(s, d)
            counts[mode] += 1
            # بعد از دانلود موفق dead نزن؛ فقط empty/delisted
            idx[s] = {"last": last, "checked": time.time(), "dead": False, "pc": _pc()}
        elif st == "empty":
            idx[s] = {"last": None, "checked": time.time(), "dead": True, "pc": _pc()}

    fails = []
    if todo:
        with ThreadPoolExecutor(max_workers=CFG["workers"]) as ex:
            futs = [ex.submit(job, s) for s in todo]
            for i, f in enumerate(as_completed(futs), 1):
                res = f.result(); record(res)
                if res[1] == "fail": fails.append(res[0])
                if i % 50 == 0 or i == len(todo):
                    log(f"  {i}/{len(todo)}"); _save_index(idx)
    if fails:
        log(f"[data] retrying {len(fails)} failed symbols...")
        time.sleep(1)
        again = []
        with ThreadPoolExecutor(max_workers=CFG["workers"]) as ex:
            for res in ex.map(job, fails):
                record(res)
                if res[1] == "fail":
                    again.append(res[0])
        fails = again
    _save_index(idx)
    if todo:
        log(f"[db] new: {counts['new']} | appended: {counts['appended']} | replaced (price adjustment): {counts['replaced']}")
    n_sym, n_rows, size = db_summary()
    log(f"[db] {n_sym} symbols | {n_rows:,} rows | {size:.1f} MB")
    if fails: log(f"[data] still failed ({len(fails)}): {fails[:20]}")
    return fails

def data_status(df, market_last=None):
    if df is None or len(df) < 30: return "no_data"
    last = pd.Timestamp(df["date"].iloc[-1]).normalize()
    ref = pd.Timestamp(market_last) if market_last is not None else pd.Timestamp(market_last_date())
    if (ref - last).days > CFG["max_stale_days"]: return "stale"
    v = df["value"].tail(20)
    if v.notna().any() and v.mean() < CFG["min_avg_value"]: return "illiquid"
    return None

# ----------------------- Timeframes ------------------------------
def to_weekly(df, today=None, include_partial=False):
    """
    هفته ایران شنبه تا چهارشنبه؛ ستون date = برچسب جمعه (برای محور چارت).
    ستون‌های واقعی: start_date, end_date, low_date. به‌طور پیش‌فرض هفته ناتمام حذف می‌شود
    (include_partial=True: هفته جاری ناتمام هم می‌آید؛ برای بررسی دستی).
    """
    today = pd.Timestamp(today or dt.date.today()).normalize()
    x = df.copy().reset_index(drop=True)
    x["week"] = x["date"] + pd.to_timedelta((4 - x["date"].dt.weekday) % 7, unit="D")
    g = x.groupby("week", sort=True)
    w = g.agg(open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"),
              volume=("volume", "sum"), value=("value", "sum"),
              start_date=("date", "first"), end_date=("date", "last"))
    w["low_date"] = x.loc[g["low"].idxmin().values, "date"].values
    w = w.dropna(subset=["close"]).reset_index().rename(columns={"week": "date"})
    if include_partial:
        return w.reset_index(drop=True)
    return w[(w["date"] - pd.Timedelta(days=1)) <= today].reset_index(drop=True)

def get_tf(df, tf, today=None):
    return df.copy().reset_index(drop=True) if tf == "D" else to_weekly(df, today)

def _col(d, name, i): return d[name].iloc[i] if name in d.columns else d["date"].iloc[i]
def low_dt(d, i): return _col(d, "low_date", i)      # روز واقعی کف
def end_dt(d, i): return _col(d, "end_date", i)      # آخرین روز معاملاتی کندل (زمان تشخیص)
def start_dt(d, i): return _col(d, "start_date", i)  # اولین روز کندل (زمان ورود)

# ----------------------- Indicators ------------------------------
def rsi_wilder(close, length):
    c = pd.Series(close, dtype=float).reset_index(drop=True)
    delta = c.diff()
    ag = delta.clip(lower=0).ewm(alpha=1/length, adjust=False, min_periods=length).mean()
    al = (-delta.clip(upper=0)).ewm(alpha=1/length, adjust=False, min_periods=length).mean()
    r = 100 - 100 / (1 + ag / al.replace(0, np.nan))
    r = r.where(~((al == 0) & (ag > 0)), 100.0)
    r = r.where(~((al == 0) & (ag == 0)), 50.0)
    return r

def pivot_lows(low, left, right):
    """کف: پایین‌ترین قیمت در left کندل قبل و right کندل بعد."""
    low = np.asarray(low, float); n = len(low); idx = []
    for i in range(left, n - right):
        w = low[i-left:i+right+1]
        if np.isnan(w).any(): continue
        if low[i] < low[i-left:i].min() and low[i] <= low[i+1:i+right+1].min():
            idx.append(i)
    return idx

# ----------------------- Divergence ------------------------------
def find_bull_divergences(df, tf, rsi_level=None):
    """
    سیگنال ۱: واگرایی مثبت. کف جدید (پیوت) با «نزدیک‌ترین کف قبلی معتبر» مقایسه می‌شود.
    شرایط کف قبلی: فاصله مجاز، قیمت کف جدید پایین‌تر (LL)، RSI کف جدید بالاتر (HL)، RSI هر دو زیر سطح،
    و بین دو کف هیچ کندلی پایین‌تر از کف جدید نباشد. سیگنال در کندل تایید پیوت ثبت می‌شود (بدون نگاه به آینده).
    """
    L, R = CFG["pivot_left"][tf], CFG["pivot_right"][tf]
    n_rsi = CFG["rsi_len"][tf]
    lvl = CFG["rsi_level"] if rsi_level is None else rsi_level
    df = df.copy()
    if len(df) < max(CFG["min_bars"][tf], n_rsi * 3):
        df["rsi"] = np.nan
        return df, []
    df["rsi"] = rsi_wilder(df["close"], n_rsi)
    lowv = df["low"].values.astype(float)
    rsiv = df["rsi"].values.astype(float)
    piv = [i for i in pivot_lows(lowv, L, R) if not np.isnan(rsiv[i])]
    sigs = []
    for k, b in enumerate(piv):
        r2, p2 = rsiv[b], lowv[b]
        if not (r2 < lvl):
            continue
        for a in reversed(piv[:k]):
            gap = b - a
            if gap > CFG["max_gap"][tf]:
                break
            if gap < CFG["min_gap"][tf]:
                continue
            if lowv[a + 1:b].min() < p2:
                continue
            if p2 < lowv[a] and r2 > rsiv[a] and rsiv[a] < lvl:
                s = b + R
                if s >= len(df):
                    break
                sigs.append({"pivot1_idx": a, "pivot2_idx": b, "signal_idx": s,
                             "pivot1_date": df["date"].iloc[a], "pivot2_date": df["date"].iloc[b],
                             "signal_date": df["date"].iloc[s],
                             "low1": lowv[a], "low2": p2,
                             "rsi1": round(float(rsiv[a]), 2), "rsi2": round(float(r2), 2)})
                break
    return df, sigs

def cross_signals(d, tf, debug=False):
    """
    سیگنال ۲: RSI از زیر سطح به سطح یا بالاتر برمی‌گردد.
    کف دوم = پایین‌ترین قیمت در همان دوره‌ی RSI زیر سطح؛ کف اول = نزدیک‌ترین پیوت تاییدشده‌ی قبلی که شرایط را دارد.
    debug=True: همه رویدادهای برگشت RSI را با دلیل رد/قبول برمی‌گرداند. d باید ستون rsi داشته باشد.
    """
    n = len(d)
    if n < max(CFG["min_bars"][tf], CFG["rsi_len"][tf] * 3) or d["rsi"].isna().all():
        return []
    L, R = CFG["pivot_left"][tf], CFG["pivot_right"][tf]
    lvl = CFG["rsi_level"]
    rsi = d["rsi"].values.astype(float)
    low = d["low"].values.astype(float)
    piv = [i for i in pivot_lows(low, L, R) if not np.isnan(rsi[i])]
    out = []

    def rej(t, reason, b2=None):
        if debug:
            out.append({"signal_idx": t, "pivot2_idx": b2, "ok": False, "reason": reason})

    for t in range(1, n):
        if np.isnan(rsi[t]) or np.isnan(rsi[t - 1]) or not (rsi[t - 1] < lvl <= rsi[t]):
            continue
        j = t - 1
        while j >= 0 and not np.isnan(rsi[j]) and rsi[j] < lvl:
            j -= 1
        start = j + 1
        b2 = start + int(np.argmin(low[start:t]))
        if b2 - L < 0 or not (low[b2] < low[b2 - L:b2].min()):
            rej(t, f"کف دوره RSI<{lvl:.0f} پایین‌ترین قیمت {L} کندل قبلش نیست", b2); continue
        if low[b2:t + 1].min() < low[b2]:
            rej(t, "بعد از کف، قیمت دوباره پایین‌تر رفته", b2); continue
        cand = [p for p in piv if p < b2 and p + R <= t]
        if not cand:
            rej(t, "پیوت قبلی تاییدشده‌ای نبود", b2); continue
        p1 = None
        for a in reversed(cand):
            gap = b2 - a
            if gap > CFG["max_gap"][tf]:
                break
            if gap < CFG["min_gap"][tf]:
                continue
            if low[a + 1:b2].min() < low[b2]:
                continue
            if low[b2] < low[a] and rsi[b2] > rsi[a] and rsi[a] < lvl and rsi[b2] < lvl:
                p1 = a
                break
        if p1 is None:
            rej(t, "هیچ کف قبلی (در بازه مجاز) شرایط LL و HL و RSI زیر سطح را نداشت", b2); continue
        rec = {"pivot1_idx": p1, "pivot2_idx": b2, "signal_idx": t,
               "pivot1_date": d["date"].iloc[p1], "pivot2_date": d["date"].iloc[b2],
               "signal_date": d["date"].iloc[t], "low1": low[p1], "low2": low[b2],
               "rsi1": round(float(rsi[p1]), 2), "rsi2": round(float(rsi[b2]), 2)}
        if debug:
            rec.update(ok=True, reason="سیگنال ۲ معتبر")
        out.append(rec)
    return out

def developing_divergences(d, tf):
    """
    مورد مشکوک (۱): کف دومِ در حال شکل‌گیری که هنوز به‌عنوان پیوت تایید نشده،
    ولی نسبت به یک کف قبلی تاییدشده LL (قیمت) و HL (RSI) است. RSI هر دو کف زیر suspect_rsi_max.
    """
    n = len(d)
    if n < max(CFG["min_bars"][tf], CFG["rsi_len"][tf] * 3) or d["rsi"].isna().all():
        return []
    L, R = CFG["pivot_left"][tf], CFG["pivot_right"][tf]
    thr = CFG["suspect_rsi_max"]
    rsi = d["rsi"].values.astype(float)
    low = d["low"].values.astype(float)
    piv = [i for i in pivot_lows(low, L, R) if not np.isnan(rsi[i])]
    out = []
    for c in range(max(L, n - R), n):
        if np.isnan(rsi[c]) or not (rsi[c] < thr):
            continue
        if not (low[c] < low[c - L:c].min()):
            continue
        if c + 1 < n and low[c] > low[c + 1:].min():
            continue
        for a in reversed([p for p in piv if p < c]):
            gap = c - a
            if gap > CFG["max_gap"][tf]:
                break
            if gap < CFG["min_gap"][tf]:
                continue
            if low[a + 1:c].min() < low[c]:
                continue
            if low[c] < low[a] and rsi[c] > rsi[a] and rsi[a] < thr:
                out.append({"pivot1_idx": a, "pivot2_idx": c, "signal_idx": n - 1,
                            "pivot1_date": d["date"].iloc[a], "pivot2_date": d["date"].iloc[c],
                            "signal_date": d["date"].iloc[n - 1], "low1": low[a], "low2": low[c],
                            "rsi1": round(float(rsi[a]), 2), "rsi2": round(float(rsi[c]), 2),
                            "remaining": R - (n - 1 - c)})
                break
    return out

def to_jalali(ts):
    try:
        import jdatetime
        return jdatetime.date.fromgregorian(date=pd.Timestamp(ts).date()).strftime("%Y/%m/%d")
    except Exception:
        return ""

def fmt(ts):
    ts = pd.Timestamp(ts)
    j = to_jalali(ts)
    return f"{j} ({ts.date()})" if j else str(ts.date())

def ensure_plotly():
    try:
        import plotly  # noqa
        return True
    except ImportError:
        log("[plotly] not installed -> installing...")
        try:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "plotly"])
            import importlib
            importlib.invalidate_caches()
            import plotly  # noqa
            return True
        except Exception as e:
            log(f"[plotly] could not install ({e}). Run: pip install plotly")
            return False

# ----------------------- Entry confirmation ----------------------
def find_confirmation(d, g, tf):
    """
    تایید ورود: اولین کندل صعودی (close>open و close>close قبلی) از کندل سیگنال تا confirm_window کندل بعد.
    اگر قبل از آن کلوز زیر کف دوم برود => باطل.
    خروجی: (conf_idx یا None, status) ؛ status در {"ok","pending","invalid","expired"}
    """
    n = len(d); s = g["signal_idx"]; win = CFG["confirm_window"][tf]
    for k in range(s, min(n - 1, s + win) + 1):
        if d["close"].iloc[k] < g["low2"]:
            return None, "invalid"
        if k > 0 and d["close"].iloc[k] > d["open"].iloc[k] and d["close"].iloc[k] > d["close"].iloc[k - 1]:
            return k, "ok"
    return None, ("expired" if s + win <= n - 1 else "pending")

# ----------------------- Backtest --------------------------------
def simulate_trade(d, e, entry, tf):
    """ورود در open کندل e. دو هدف و حد ضرر. اگر در یک کندل هم حد ضرر و هم هدف لمس شود، حد ضرر فرض می‌شود."""
    n = len(d); cost = CFG["bt_round_trip_cost"]
    stop = entry * (1 - CFG["sl"]); t1 = entry * (1 + CFG["tp1"]); t2 = entry * (1 + CFG["tp2"])
    last = min(n - 1, e + CFG["bt_max_hold"][tf] - 1)
    leg = {1: None, 2: None}; hit = {1: None, 2: None}; reason = None
    for k in range(e, last + 1):
        if d["low"].iloc[k] <= stop:
            px = stop if k == e else min(stop, d["open"].iloc[k])
            for j in (1, 2):
                if leg[j] is None: leg[j] = (k, px)
            reason = "stop"; break
        if leg[1] is None and d["high"].iloc[k] >= t1:
            leg[1] = (k, t1); hit[1] = k
        if leg[2] is None and d["high"].iloc[k] >= t2:
            leg[2] = (k, t2); hit[2] = k
        if leg[1] is not None and leg[2] is not None:
            reason = "tp2"; break
    if reason is None:
        reason = "open_at_end" if (last == n - 1 and last - e + 1 < CFG["bt_max_hold"][tf]) else "time"
        for j in (1, 2):
            if leg[j] is None: leg[j] = (last, d["close"].iloc[last])
    sh = CFG["tp1_share"]
    ret = sh * (leg[1][1] / entry - 1) + (1 - sh) * (leg[2][1] / entry - 1) - cost
    exit_i = max(leg[1][0], leg[2][0])
    out = {"timeframe": tf, "entry_date": d["date"].iloc[e].date(), "entry": entry,
           "exit_date": d["date"].iloc[exit_i].date(), "bars_held": exit_i - e + 1, "reason": reason, "return": ret}
    for j, key in ((1, "tp1"), (2, "tp2")):
        if hit[j] is not None:
            out[f"{key}_bars"] = hit[j] - e + 1
            out[f"{key}_days"] = (d["date"].iloc[hit[j]] - d["date"].iloc[e]).days + 1
        else:
            out[f"{key}_bars"] = np.nan; out[f"{key}_days"] = np.nan
    return out, exit_i

def backtest_symbol(d, sigs, tf):
    trades, next_free = [], 0
    for g in sigs:
        conf, st = find_confirmation(d, g, tf)
        if st != "ok": continue
        e = conf + 1
        if e >= len(d) or e < next_free: continue
        entry = d["open"].iloc[e]
        if not entry or np.isnan(entry): entry = d["close"].iloc[e]
        t, exit_i = simulate_trade(d, e, entry, tf)
        trades.append(t); next_free = exit_i + 1
    return trades

def _tfname(k): return "روزانه" if k == "D" else "هفتگی"

# ----------------------- Expectancy (چشم‌انداز انتظار) -----------------------
_EXPECTANCY_CACHE = None

def _default_expectancy():
    """پیش‌فرض بر اساس آخرین بک‌تست ۵ سالهٔ همین پروژه (اگر JSON نباشد)."""
    return {
        "D": {"win_rate_pct": 59.1, "avg_return_pct": 4.72, "median_return_pct": 13.96,
              "avg_win_pct": 15.22, "avg_hold_days": 42.8, "trades": 455},
        "W": {"win_rate_pct": 59.9, "avg_return_pct": 5.2, "median_return_pct": 16.9,
              "avg_win_pct": 15.82, "avg_hold_days": 36.4, "trades": 319},
        "ALL": {"win_rate_pct": 59.4, "avg_return_pct": 4.91, "median_return_pct": 16.9,
                "avg_win_pct": 15.47, "avg_hold_days": 40.2, "trades": 774},
    }

def load_expectancy():
    """آمار تاریخی به تفکیک تایم‌فریم برای ستون چشم‌انداز هر ردیف."""
    global _EXPECTANCY_CACHE
    if _EXPECTANCY_CACHE is not None:
        return _EXPECTANCY_CACHE
    out = _default_expectancy()
    path = os.path.join(CFG["out_dir"], CFG.get("expectancy_json") or "report_backtest_5y.json")
    try:
        with open(path, "r", encoding="utf-8") as f:
            blob = json.load(f)
        for row in blob.get("by_timeframe") or []:
            name = row.get("timeframe")
            key = "D" if name == "روزانه" else ("W" if name == "هفتگی" else "ALL")
            out[key] = {
                "win_rate_pct": row.get("win_rate_pct"),
                "avg_return_pct": row.get("avg_return_pct"),
                "median_return_pct": row.get("median_return_pct"),
                "avg_win_pct": row.get("avg_win_pct"),
                "avg_hold_days": row.get("avg_hold_days"),
                "trades": row.get("trades"),
            }
    except Exception:
        pass
    _EXPECTANCY_CACHE = out
    return out

def expectancy_blob(tf):
    """
    برای هر ردیف: چند روز صبر، با چه احتمال، چه بازده‌ای (از آمار تاریخی همان تایم‌فریم).
    tf: 'D' | 'W' | 'روزانه' | 'هفتگی'
    """
    if not CFG.get("show_expectancy", True):
        return {}
    key = "D" if tf in ("D", "روزانه") else ("W" if tf in ("W", "هفتگی") else "ALL")
    e = load_expectancy().get(key) or load_expectancy()["ALL"]
    days = e.get("avg_hold_days")
    win = e.get("win_rate_pct")
    exp = e.get("avg_return_pct")
    win_avg = e.get("avg_win_pct")
    med = e.get("median_return_pct")
    outlook = (f"حدود {days:.0f} روز صبر · احتمال موفقیت {win:.0f}٪ · "
               f"بازده مورد انتظار ~{exp:.1f}٪ (اگر موفق ~{win_avg:.0f}٪ / میانه {med:.0f}٪)")
    return {
        "روز انتظار": round(float(days), 1) if days is not None else "-",
        "احتمال موفقیت ٪": round(float(win), 1) if win is not None else "-",
        "بازده مورد انتظار ٪": round(float(exp), 2) if exp is not None else "-",
        "بازده در صورت موفقیت ٪": round(float(win_avg), 2) if win_avg is not None else "-",
        "چشم‌انداز": outlook,
    }

def apply_expectancy(rows, tf_col="تایم‌فریم"):
    if not CFG.get("show_expectancy", True) or not rows:
        return rows
    out = []
    for r in rows:
        nr = dict(r)
        nr.update(expectancy_blob(nr.get(tf_col, "ALL")))
        out.append(nr)
    return out

def summarize(tr):
    cols = ["تایم‌فریم", "تعداد معامله", "win rate ٪", "میانگین بازده ٪", "میانه بازده ٪", "میانگین سود ٪",
            "میانگین زیان ٪", "profit factor", f"رسیدن به {CFG['tp1']*100:.0f}٪ (قبل از حد ضرر)",
            f"رسیدن به {CFG['tp2']*100:.0f}٪", "خورد حد ضرر ٪", "خروج زمانی ٪", "میانگین کندل نگهداری"]
    if tr is None or tr.empty: return pd.DataFrame(columns=cols)
    out = []
    for name, g in [(_tfname(k), g) for k, g in tr.groupby("timeframe")] + [("کل", tr)]:
        r = g["return"]; w = r[r > 0]; l = r[r <= 0]
        pf = w.sum() / abs(l.sum()) if len(l) and l.sum() != 0 else np.inf
        out.append([name, len(g), round((r > 0).mean() * 100, 1), round(r.mean() * 100, 2), round(r.median() * 100, 2),
                    round(w.mean() * 100, 2) if len(w) else 0.0, round(l.mean() * 100, 2) if len(l) else 0.0,
                    round(pf, 2) if np.isfinite(pf) else "∞",
                    round(g["tp1_bars"].notna().mean() * 100, 1), round(g["tp2_bars"].notna().mean() * 100, 1),
                    round((g["reason"] == "stop").mean() * 100, 1),
                    round(g["reason"].isin(["time", "open_at_end"]).mean() * 100, 1),
                    round(g["bars_held"].mean(), 1)])
    return pd.DataFrame(out, columns=cols)

def time_to_target(tr):
    cols = ["تایم‌فریم", "هدف", "تعداد رسیده", "میانه (کندل)", "میانگین (کندل)", "٪25 (کندل)", "٪75 (کندل)",
            "میانه (روز تقویمی)", "میانگین (روز تقویمی)"]
    if tr is None or tr.empty: return pd.DataFrame(columns=cols)
    rows = []
    for k, g in tr.groupby("timeframe"):
        for key, lab in (("tp1", f"{CFG['tp1']*100:.0f}٪"), ("tp2", f"{CFG['tp2']*100:.0f}٪")):
            b = g[f"{key}_bars"].dropna(); dd = g[f"{key}_days"].dropna()
            if b.empty:
                rows.append([_tfname(k), lab, 0] + ["-"] * 6); continue
            rows.append([_tfname(k), lab, len(b), round(b.median(), 1), round(b.mean(), 1),
                         round(b.quantile(.25), 1), round(b.quantile(.75), 1), round(dd.median(), 1), round(dd.mean(), 1)])
    return pd.DataFrame(rows, columns=cols)

# ----------------------- Manual review ---------------------------
def manual_review_row(s, raw, tf):
    """
    بررسی دستی: اگر RSI آخرین کندل زیر آستانه است، یک ردیف برای بررسی چشمی برمی‌گرداند.
    روزانه: آخرین کندل روزانه. هفتگی: شامل کندل هفته‌ی جاری ناتمام هم می‌شود.
    """
    lvl, thr = CFG["rsi_level"], CFG["suspect_rsi_max"]
    base = raw.reset_index(drop=True) if tf == "D" else to_weekly(raw, include_partial=True)
    n_rsi = CFG["rsi_len"][tf]
    if len(base) < max(CFG["min_bars"][tf], n_rsi * 3):
        return None
    d = base.copy()
    d["rsi"] = rsi_wilder(d["close"], n_rsi)
    rsi = d["rsi"].values.astype(float)
    low = d["low"].values.astype(float)
    n = len(d)
    if np.isnan(rsi[-1]) or not (rsi[-1] < lvl):
        return None
    j = n - 1
    while j >= 0 and not np.isnan(rsi[j]) and rsi[j] < lvl:
        j -= 1
    start = j + 1
    b = start + int(np.argmin(low[start:]))
    mi = start + int(np.nanargmin(rsi[start:]))
    L, R = CFG["pivot_left"][tf], CFG["pivot_right"][tf]
    piv = [p for p in pivot_lows(low, L, R) if p < start and not np.isnan(rsi[p]) and rsi[p] < thr]
    prev = None
    for p in reversed(piv):
        gap = b - p
        if gap > CFG["max_gap"][tf]:
            break
        if gap < CFG["min_gap"][tf]:
            continue
        prev = p
        break
    if prev is None:
        cmp_txt, prev_day, prev_info = "کف قبلی مناسب پیدا نشد", "-", "-"
    else:
        ll, hl = low[b] < low[prev], rsi[b] > rsi[prev]
        cmp_txt = ("قیمت LL و RSI HL ← واگرایی احتمالی" if ll and hl else
                   "قیمت LL ولی RSI هم پایین‌تر" if ll else "کف قیمت بالاتر از کف قبلی")
        prev_day, prev_info = fmt(low_dt(d, prev)), f"{low[prev]:.0f} / {rsi[prev]:.1f}"
    close = float(d["close"].iloc[-1])
    partial = tf == "W" and (pd.Timestamp(d["date"].iloc[-1]) - pd.Timedelta(days=1)) > pd.Timestamp(dt.date.today())
    avg_val = raw["value"].tail(20).mean() if "value" in raw.columns else np.nan
    prev_rsi = rsi[-2] if n > 1 and not np.isnan(rsi[-2]) else np.nan
    row = {"نماد": s, "آخرین قیمت": round(close, 1), "RSI": round(float(rsi[-1]), 2),
           "RSI کندل قبل": None if np.isnan(prev_rsi) else round(float(prev_rsi), 2),
           f"کندل متوالی زیر {lvl:.0f}": n - start,
           "کمترین RSI دوره": round(float(rsi[mi]), 2), "روز کمترین RSI": fmt(end_dt(d, mi)),
           "کف قیمت دوره": round(float(low[b]), 1), "روز کف دوره": fmt(low_dt(d, b)),
           "فاصله قیمت از کف دوره ٪": round((close / low[b] - 1) * 100, 1),
           "کف قبلی (روز)": prev_day, "قیمت / RSI کف قبلی": prev_info, "مقایسه با کف قبلی": cmp_txt,
           "ارزش معاملات ۲۰ روزه (میلیارد ریال)": None if pd.isna(avg_val) else round(float(avg_val) / 1e9, 1)}
    if tf == "W":
        row["کندل هفته جاری"] = "ناتمام" if partial else "کامل"
    row["وضعیت در اسکنر"] = "-"
    return row

# ----------------------- Analysis --------------------------------
def _sus_row(s, tf, d, g, kind, note, remain="-"):
    return {"نماد": s, "تایم‌فریم": _tfname(tf), "نوع": kind, "توضیح": note,
            "روز کف دوم": fmt(low_dt(d, g["pivot2_idx"])), "RSI کف دوم": g["rsi2"],
            "روز کف اول": fmt(low_dt(d, g["pivot1_idx"])), "RSI کف اول": g["rsi1"],
            "کندل مانده تا تایید کف": remain,
            "آخرین قیمت": float(d["close"].iloc[-1]), "آخرین RSI": round(float(d["rsi"].iloc[-1]), 2)}

def _info_to_json(info):
    out = {}
    for k, v in info.items():
        if v is None or (isinstance(v, float) and (np.isnan(v) if isinstance(v, float) else False)):
            out[k] = None
        elif isinstance(v, (np.floating, float)):
            out[k] = float(v)
        elif isinstance(v, (np.integer, int)):
            out[k] = int(v)
        else:
            out[k] = v
    return out

def analyze_symbol(s, market_last):
    """اسکن یک نماد. خروجی برای کش و ادغام آماده است."""
    raw = load_cached(s)
    st = data_status(raw, market_last)
    if st:
        return {"skip": st, "rows": [], "chart_specs": [], "trades": [], "sus_rows": [],
                "sus_chart_specs": [], "man": {"D": None, "W": None}, "last_date": None}
    lvl, thr = CFG["rsi_level"], CFG["suspect_rsi_max"]
    rows, chart_specs, trades, sus_rows, sus_chart_specs = [], [], [], [], []
    man = {"D": None, "W": None}
    ld = str(pd.Timestamp(raw["date"].iloc[-1]).date())
    for tf in ("D", "W"):
        if CFG["manual_enabled"]:
            try:
                mr = manual_review_row(s, raw, tf)
                if mr is not None:
                    man[tf] = mr
            except Exception as e:
                log(f"[manual] {s} {tf}: {e}")
        try:
            d, sigs = find_bull_divergences(get_tf(raw, tf), tf)
        except Exception as e:
            log(f"[analyze] {s} {tf}: {e}")
            continue
        n = len(d)
        if CFG["run_backtest"]:
            for t in backtest_symbol(d, sigs, tf):
                t["symbol"] = s
                trades.append(_trade_to_json(t))
        for g in sigs:
            if g["signal_idx"] < n - CFG["recent_bars"][tf]:
                continue
            conf, cs = find_confirmation(d, g, tf)
            if cs in ("invalid", "expired"):
                continue
            info = {"conf_idx": conf, "entry": None, "stop": None, "t1": None, "t2": None}
            last_close = float(d["close"].iloc[-1]); pnl = None
            if cs == "pending":
                status = "در انتظار کندل صعودی"; ref = last_close
            elif conf == n - 1:
                status = "تایید شد - ورود کندل بعد"; ref = last_close
            else:
                e = conf + 1; ref = float(d["open"].iloc[e]); after = d.iloc[e:]
                if (after["low"] <= ref * (1 - CFG["sl"])).any(): status = "حد ضرر خورده"
                elif (after["high"] >= ref * (1 + CFG["tp1"])).any(): status = "به هدف اول رسیده"
                else: status = "در معامله (وارد شده)"
                pnl = round((last_close / ref - 1) * 100, 2)
            if cs != "pending":
                info.update(entry=ref, stop=ref * (1 - CFG["sl"]), t1=ref * (1 + CFG["tp1"]), t2=ref * (1 + CFG["tp2"]))
            rows.append({"نماد": s, "تایم‌فریم": _tfname(tf), "وضعیت": status,
                         "تاریخ سیگنال (= روز کف دوم)": fmt(low_dt(d, g["pivot2_idx"])),
                         "تاریخ تشخیص (تایید پیوت)": fmt(end_dt(d, g["signal_idx"])),
                         "قیمت ورود (تقریبی)": round(ref, 1) if cs != "pending" else "-",
                         "حد ضرر": round(info["stop"], 1) if info["stop"] else "-",
                         "هدف اول": round(info["t1"], 1) if info["t1"] else "-",
                         "هدف دوم": round(info["t2"], 1) if info["t2"] else "-",
                         "سود/زیان فعلی ٪": pnl,
                         "تاریخ کف اول": fmt(low_dt(d, g["pivot1_idx"])), "RSI کف اول": g["rsi1"],
                         "RSI کف دوم": g["rsi2"],
                         "آخرین قیمت": last_close, "آخرین RSI": round(float(d["rsi"].iloc[-1]), 2)})
            chart_specs.append({"tf": tf, "g": _g_to_json(g), "info": _info_to_json(info)})
        if CFG["suspect_enabled"]:
            try:
                for g in developing_divergences(d, tf):
                    both = g["rsi1"] < lvl and g["rsi2"] < lvl
                    note = ("همه شرایط برقرار است، فقط کف دوم هنوز تایید نشده" if both
                            else f"کف دوم تایید نشده و RSI یکی از کف‌ها بالای {lvl:.0f} است (زیر {thr:.0f})")
                    sus_rows.append(_sus_row(s, tf, d, g, "در حال شکل‌گیری (زودهنگام)", note, g["remaining"]))
                    sus_chart_specs.append({"tf": tf, "g": _g_to_json(g), "info": {"conf_idx": None}})
                _, relaxed = find_bull_divergences(get_tf(raw, tf), tf, rsi_level=thr)
                for g in relaxed:
                    if g["signal_idx"] >= n - CFG["recent_bars"][tf] and (g["rsi1"] >= lvl or g["rsi2"] >= lvl):
                        note = f"واگرایی کامل ولی RSI کف‌ها ({g['rsi1']} و {g['rsi2']}) بالای {lvl:.0f} است"
                        sus_rows.append(_sus_row(s, tf, d, g, "RSI کمی بالای آستانه", note))
                        sus_chart_specs.append({"tf": tf, "g": _g_to_json(g), "info": {"conf_idx": None}})
            except Exception as e:
                log(f"[suspect] {s} {tf}: {e}")
    return {"skip": None, "rows": rows, "chart_specs": chart_specs, "trades": trades,
            "sus_rows": sus_rows, "sus_chart_specs": sus_chart_specs, "man": man, "last_date": ld}

def _hydrate_charts(items):
    """از مشخصات کش‌شده، چارت زنده می‌سازد (فقط برای نمادهای سیگنال/مشکوک)."""
    out = []
    by_sym = {}
    for s, spec in items:
        by_sym.setdefault(s, []).append(spec)
    for s, specs in by_sym.items():
        raw = load_cached(s)
        if raw is None:
            continue
        tf_cache = {}
        for spec in specs:
            tf = spec["tf"]
            if tf not in tf_cache:
                try:
                    d, _ = find_bull_divergences(get_tf(raw, tf), tf)
                except Exception:
                    continue
                tf_cache[tf] = d
            d = tf_cache[tf]
            g = dict(spec["g"])
            for k in ("pivot1_date", "pivot2_date", "signal_date"):
                if k in g:
                    g[k] = pd.Timestamp(g[k])
            for k in ("pivot1_idx", "pivot2_idx", "signal_idx"):
                if k in g:
                    g[k] = int(g[k])
            info = dict(spec.get("info") or {})
            if info.get("conf_idx") is not None:
                info["conf_idx"] = int(info["conf_idx"])
            out.append((s, tf, d, g, info))
    return out

def analyze(symbols, force=False):
    """
    اسکن افزایشی: فقط نمادهایی که data_last یا تنظیمات اسکن عوض شده دوباره محاسبه می‌شوند.
    بقیه از scan_cache خوانده می‌شوند.
    """
    stats = {"total": len(symbols), "no_data": 0, "stale": 0, "illiquid": 0, "ok": 0, "last_date": None,
             "rescan": 0, "from_cache": 0}
    mlast = market_last_date()
    lasts = symbol_last_dates(symbols)
    fp = _cfg_fingerprint()
    cached = {} if force or not CFG.get("incremental_scan", True) else _scan_cache_load_many(symbols)

    todo, reuse = [], {}
    for s in symbols:
        data_last = lasts.get(s)
        hit = cached.get(s)
        if (not force and hit and hit.get("data_last") == data_last and hit.get("cfg_hash") == fp
                and data_last is not None):
            reuse[s] = hit
        else:
            todo.append(s)

    log(f"[analyze] symbols: {len(symbols)} | rescan: {len(todo)} | cache hit: {len(reuse)} | market last: {mlast}")
    stats["rescan"] = len(todo)
    stats["from_cache"] = len(reuse)

    results = {}
    cache_writes = []

    def _run_one(s):
        return s, analyze_symbol(s, mlast)

    if todo:
        workers = max(1, int(CFG.get("analyze_workers", 4)))
        if workers == 1 or len(todo) < 8:
            done = 0
            for s in todo:
                sym, payload = _run_one(s)
                results[sym] = payload
                done += 1
                if done % 100 == 0 or done == len(todo):
                    log(f"  scan {done}/{len(todo)}")
        else:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futs = [ex.submit(_run_one, s) for s in todo]
                done = 0
                for f in as_completed(futs):
                    sym, payload = f.result()
                    results[sym] = payload
                    done += 1
                    if done % 100 == 0 or done == len(todo):
                        log(f"  scan {done}/{len(todo)}")

        for s in todo:
            payload = results[s]
            data_last = lasts.get(s) or payload.get("last_date")
            cache_writes.append((s, data_last, fp, payload.get("skip"), {
                "rows": payload["rows"],
                "chart_specs": payload["chart_specs"],
                "trades": payload["trades"],
                "sus_rows": payload["sus_rows"],
                "sus_chart_specs": payload["sus_chart_specs"],
                "man": payload["man"],
                "last_date": payload.get("last_date"),
            }))
        _scan_cache_save_many(cache_writes)

    rows, trades, sus_rows = [], [], []
    chart_items, sus_chart_items = [], []
    man = {"D": [], "W": []}

    def _ingest(s, body, skip):
        if skip:
            stats[skip] = stats.get(skip, 0) + 1
            return
        stats["ok"] += 1
        ld = body.get("last_date")
        if ld:
            ts = pd.Timestamp(ld)
            if stats["last_date"] is None or ts > stats["last_date"]:
                stats["last_date"] = ts
        rows.extend(body.get("rows") or [])
        trades.extend(body.get("trades") or [])
        sus_rows.extend(body.get("sus_rows") or [])
        for spec in body.get("chart_specs") or []:
            chart_items.append((s, spec))
        for spec in body.get("sus_chart_specs") or []:
            sus_chart_items.append((s, spec))
        for tf in ("D", "W"):
            mr = (body.get("man") or {}).get(tf)
            if mr:
                man[tf].append(mr)

    for s, hit in reuse.items():
        _ingest(s, hit.get("payload") or {}, hit.get("skip"))
    for s in todo:
        payload = results[s]
        _ingest(s, payload, payload.get("skip"))

    # چشم‌انداز انتظار (روز / احتمال / سود) روی ردیف‌های نهایی
    rows = apply_expectancy(rows)
    sus_rows = apply_expectancy(sus_rows)

    # وضعیت هر نماد در اسکنر برای جدول‌های بررسی دستی
    sig_set = {(r["نماد"], r["تایم‌فریم"]) for r in rows}
    sus_set = {(r["نماد"], r["تایم‌فریم"]) for r in sus_rows}
    for tf in ("D", "W"):
        for r in man[tf]:
            key = (r["نماد"], _tfname(tf))
            r["وضعیت در اسکنر"] = "سیگنال" if key in sig_set else ("مشکوک" if key in sus_set else "-")
            if CFG.get("show_expectancy", True):
                r.update(expectancy_blob(tf))

    charts = _hydrate_charts(chart_items)
    sus_charts = _hydrate_charts(sus_chart_items)
    tr = pd.DataFrame(trades)
    man_df = {tf: pd.DataFrame(man[tf]) for tf in ("D", "W")}
    return (pd.DataFrame(rows), charts, tr, summarize(tr), time_to_target(tr), stats,
            pd.DataFrame(sus_rows), sus_charts, man_df)

# ----------------------- Charts ----------------------------------
def make_chart(sym, tf, d, g, info, first=False):
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots
    n = len(d)
    lo = max(0, g["pivot1_idx"] - CFG["chart_bars_before"][tf]); w = d.iloc[lo:n]
    xs = [str(x.date()) for x in w["date"]]
    jal = [to_jalali(x) or str(x.date()) for x in w["date"]]
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.06, row_heights=[0.66, 0.34],
                        subplot_titles=("قیمت", f"RSI ({CFG['rsi_len'][tf]})"))
    fig.add_trace(go.Candlestick(x=xs, open=w["open"], high=w["high"], low=w["low"], close=w["close"],
                                 name="قیمت", text=jal,
                                 increasing_line_color="#0f766e", decreasing_line_color="#b45309",
                                 increasing_fillcolor="#14b8a6", decreasing_fillcolor="#f59e0b"), row=1, col=1)
    x1, x2 = str(g["pivot1_date"].date()), str(g["pivot2_date"].date())
    fig.add_trace(go.Scatter(x=[x1, x2], y=[g["low1"], g["low2"]], mode="lines+markers+text",
                             line=dict(color="#be123c", width=2, dash="dash"),
                             marker=dict(size=10, symbol="triangle-up", color="#be123c"),
                             text=["کف ۱", "کف ۲ (LL)"], textposition="bottom center", name="کف قیمت"), row=1, col=1)
    ymin, ymax = w["low"].min(), w["high"].max()
    if info.get("conf_idx") is not None:
        c = info["conf_idx"]
        fig.add_trace(go.Scatter(x=[str(d["date"].iloc[c].date())], y=[d["high"].iloc[c]], mode="markers+text",
                                 marker=dict(size=13, symbol="star", color="#ca8a04", line=dict(color="#1c1917", width=1)),
                                 text=["تایید"], textposition="top center", name="کندل تایید"), row=1, col=1)
    if info.get("entry"):
        for y, col, lab in ((info["stop"], "#be123c", "حد ضرر"), (info["entry"], "#57534e", "ورود"),
                            (info["t1"], "#0f766e", "هدف ۱"), (info["t2"], "#115e59", "هدف ۲")):
            fig.add_hline(y=y, line=dict(color=col, width=1, dash="dot"), annotation_text=lab, row=1, col=1)
        ymin = min(ymin, info["stop"]); ymax = max(ymax, info["t2"])
    fig.update_yaxes(range=[ymin * 0.98, ymax * 1.03], row=1, col=1, gridcolor="#e7e5e4")
    fig.add_trace(go.Scatter(x=xs, y=w["rsi"], mode="lines", line=dict(color="#0e7490", width=2), name="RSI"), row=2, col=1)
    fig.add_trace(go.Scatter(x=[x1, x2], y=[g["rsi1"], g["rsi2"]], mode="lines+markers+text",
                             line=dict(color="#047857", width=2, dash="dash"), marker=dict(size=10, color="#047857"),
                             text=[f'{g["rsi1"]}', f'{g["rsi2"]} (HL)'], textposition="top center", name="کف RSI"), row=2, col=1)
    fig.add_hline(y=CFG["rsi_level"], line=dict(color="#be123c", width=1, dash="dot"), row=2, col=1)
    fig.add_hline(y=70, line=dict(color="#a8a29e", width=1, dash="dot"), row=2, col=1)
    xs_sig = str(g["signal_date"].date())
    fig.add_shape(type="line", x0=xs_sig, x1=xs_sig, y0=0, y1=1, xref="x", yref="paper",
                  line=dict(color="#c2410c", width=2, dash="dot"))
    step = max(1, len(xs) // 10)
    fig.update_xaxes(type="category", tickmode="array", tickvals=xs[::step], ticktext=jal[::step],
                     rangeslider_visible=False, gridcolor="#f5f5f4")
    fig.update_yaxes(range=[0, 100], row=2, col=1, gridcolor="#e7e5e4")
    fig.update_layout(height=620, margin=dict(l=48, r=24, t=56, b=28),
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="#fafaf9",
                      font=dict(family="Vazirmatn, Tahoma, sans-serif", color="#1c1917", size=12),
                      title=dict(text=f"{sym} · {_tfname(tf)} · کف دوم {to_jalali(low_dt(d, g['pivot2_idx']))}",
                                 x=0.5, xanchor="center", font=dict(size=15)),
                      showlegend=False)
    return fig.to_html(full_html=False, include_plotlyjs=True if first else False, config={"displayModeBar": False, "responsive": True})

# ----------------------- HTML report -----------------------------
CSS = r"""
:root{
  --bg:#f3f1ec; --bg2:#e8efe9; --ink:#1c1917; --muted:#78716c; --line:#d6d3d1;
  --panel:#fffdf8; --panel2:#f7f4ee; --brand:#0f766e; --brand-ink:#134e4a;
  --accent:#c2410c; --ok:#047857; --warn:#b45309; --danger:#be123c; --chip:#ecfdf5;
  --shadow:0 10px 30px rgba(28,25,23,.06); --radius:18px;
}
*{box-sizing:border-box}
html{scroll-behavior:smooth}
body{
  margin:0; color:var(--ink); background:
    radial-gradient(1200px 500px at 100% -10%, #d9ebe4 0%, transparent 55%),
    radial-gradient(900px 420px at -10% 0%, #f3e7d8 0%, transparent 50%),
    var(--bg);
  font-family:"Vazirmatn",Tahoma,Arial,sans-serif; line-height:1.7;
}
a{color:var(--brand-ink); text-decoration:none}
.wrap{width:min(1180px, calc(100% - 32px)); margin:0 auto; padding:28px 0 64px}
.topbar{
  position:sticky; top:0; z-index:40; backdrop-filter:blur(10px);
  background:rgba(243,241,236,.86); border-bottom:1px solid rgba(214,211,209,.7);
}
.topbar-inner{width:min(1180px, calc(100% - 32px)); margin:0 auto; display:flex; gap:16px; align-items:center; justify-content:space-between; padding:12px 0}
.brand{display:flex; flex-direction:column; gap:2px; min-width:0}
.brand strong{font-size:15px; letter-spacing:-.01em}
.brand span{font-size:12px; color:var(--muted)}
.nav{display:flex; flex-wrap:wrap; gap:8px; justify-content:flex-end}
.nav a{
  font-size:13px; color:var(--ink); padding:8px 12px; border:1px solid transparent; border-radius:999px;
  background:transparent; transition:background .2s ease, border-color .2s ease;
}
.nav a:hover{background:#fff; border-color:var(--line)}
.refresh-btn{
  font:inherit; font-size:13px; font-weight:600; cursor:pointer;
  color:#ecfdf5; background:var(--brand); border:1px solid var(--brand);
  padding:8px 14px; border-radius:999px;
}
.refresh-btn:hover{filter:brightness(1.05)}
.refresh-btn:disabled{opacity:.65; cursor:wait}
.refresh-status{font-size:12px; color:var(--muted); max-width:220px}
.hero{
  margin-top:28px; padding:28px 28px 24px; border:1px solid rgba(15,118,110,.12);
  border-radius:28px; background:
    linear-gradient(135deg, rgba(255,253,248,.96), rgba(232,239,233,.92));
  box-shadow:var(--shadow);
}
.kicker{display:inline-flex; align-items:center; gap:8px; color:var(--brand); font-size:13px; font-weight:600; margin-bottom:10px}
.kicker i{width:8px; height:8px; border-radius:50%; background:var(--brand); display:inline-block}
.hero h1{margin:0; font-size:clamp(28px, 4vw, 40px); line-height:1.25; letter-spacing:-.03em; color:var(--brand-ink)}
.hero p{margin:10px 0 0; max-width:62ch; color:var(--muted); font-size:15px}
.meta{display:flex; flex-wrap:wrap; gap:10px; margin-top:18px}
.pill{
  display:inline-flex; align-items:center; gap:8px; padding:8px 12px; border-radius:999px;
  background:#fff; border:1px solid var(--line); font-size:13px; color:var(--ink);
}
.pill b{font-weight:700}
.pill .dot{width:7px; height:7px; border-radius:50%; background:var(--brand)}
.pill.warn .dot{background:var(--warn)}
.pill.danger .dot{background:var(--danger)}
.metrics{display:grid; grid-template-columns:repeat(4,1fr); gap:12px; margin-top:18px}
.metric{padding:14px 16px; border-radius:16px; background:rgba(255,255,255,.72); border:1px solid rgba(214,211,209,.8)}
.metric .label{font-size:12px; color:var(--muted)}
.metric .value{font-size:22px; font-weight:700; margin-top:4px; letter-spacing:-.02em}
.section{margin-top:34px}
.section-head{display:flex; align-items:end; justify-content:space-between; gap:16px; margin-bottom:12px; flex-wrap:wrap}
.section-head h2{margin:0; font-size:22px; letter-spacing:-.02em}
.section-head p{margin:4px 0 0; color:var(--muted); font-size:13px; max-width:70ch}
.count{
  min-width:42px; height:32px; padding:0 12px; border-radius:999px; display:inline-flex; align-items:center; justify-content:center;
  background:var(--chip); color:var(--ok); font-weight:700; font-size:13px; border:1px solid #a7f3d0;
}
.toolbar{display:flex; flex-wrap:wrap; gap:10px; margin:0 0 12px}
.search{
  flex:1; min-width:220px; border:1px solid var(--line); background:#fff; border-radius:12px;
  padding:11px 14px; font:inherit; color:var(--ink); outline:none;
}
.search:focus{border-color:#99f6e4; box-shadow:0 0 0 3px rgba(15,118,110,.12)}
.panel{
  background:var(--panel); border:1px solid rgba(214,211,209,.9); border-radius:var(--radius);
  box-shadow:var(--shadow); overflow:hidden;
}
.panel-body{padding:16px 18px}
.note{color:var(--muted); font-size:13px; margin:0 0 12px}
.empty{
  padding:28px 18px; text-align:center; color:var(--muted); background:
    linear-gradient(180deg, #fff, #f7f4ee); border-radius:16px; border:1px dashed var(--line);
}
.table-wrap{overflow:auto; border-radius:14px; border:1px solid var(--line); background:#fff}
table.data{border-collapse:separate; border-spacing:0; width:100%; min-width:720px; font-size:13px}
table.data th, table.data td{padding:11px 12px; text-align:center; border-bottom:1px solid #f0eeea; white-space:nowrap}
table.data th{
  position:sticky; top:0; background:#134e4a; color:#ecfdf5; font-weight:600; z-index:1;
}
table.data tr:hover td{background:#f7fbf9}
table.data tr:last-child td{border-bottom:0}
.status{
  display:inline-flex; align-items:center; justify-content:center; padding:4px 10px; border-radius:999px;
  font-size:12px; font-weight:600; border:1px solid transparent;
}
.status-ok{background:#ecfdf5; color:#047857; border-color:#a7f3d0}
.status-wait{background:#fff7ed; color:#c2410c; border-color:#fed7aa}
.status-bad{background:#fff1f2; color:#be123c; border-color:#fecdd3}
.status-neutral{background:#f5f5f4; color:#57534e; border-color:#e7e5e4}
.chart-block{margin-top:14px; padding:8px; border-radius:16px; background:#fff; border:1px solid var(--line)}
.chart-block + .chart-block{margin-top:12px}
.details{margin-top:14px}
.details summary{
  cursor:pointer; list-style:none; display:flex; align-items:center; justify-content:space-between;
  gap:12px; padding:12px 14px; border-radius:14px; background:var(--panel2); border:1px solid var(--line);
  font-weight:600; font-size:14px;
}
.details summary::-webkit-details-marker{display:none}
.details[open] summary{border-radius:14px 14px 0 0; border-bottom-color:transparent}
.details .rules{padding:14px 16px; border:1px solid var(--line); border-top:0; border-radius:0 0 14px 14px; background:#fff; color:var(--muted); font-size:13px}
.rules ul{margin:8px 0 0; padding-right:18px}
.alert{
  margin-top:12px; padding:12px 14px; border-radius:14px; background:#fff7ed; color:#9a3412;
  border:1px solid #fed7aa; font-size:13px;
}
.footer{
  margin-top:40px; padding:16px 18px; border-radius:16px; background:rgba(28,25,23,.04);
  color:var(--muted); font-size:12px; border:1px solid var(--line);
}
@media (max-width:900px){
  .metrics{grid-template-columns:repeat(2,1fr)}
  .topbar-inner{flex-direction:column; align-items:stretch}
  .nav{justify-content:flex-start}
}
@media (max-width:560px){
  .wrap{width:min(100% - 20px, 1180px)}
  .hero{padding:22px 18px}
  .metrics{grid-template-columns:1fr}
}
"""

JS = r"""
(function(){
  function bindSearch(inputId, tableId){
    var input = document.getElementById(inputId);
    var table = document.getElementById(tableId);
    if(!input || !table) return;
    var rows = Array.prototype.slice.call(table.querySelectorAll('tbody tr'));
    input.addEventListener('input', function(){
      var q = (input.value || '').trim().toLowerCase();
      rows.forEach(function(row){
        var text = (row.getAttribute('data-search') || row.textContent || '').toLowerCase();
        row.style.display = !q || text.indexOf(q) !== -1 ? '' : 'none';
      });
    });
  }
  bindSearch('q-signals', 'tbl-signals');
  bindSearch('q-suspects', 'tbl-suspects');
  bindSearch('q-manual-d', 'tbl-manual-d');
  bindSearch('q-manual-w', 'tbl-manual-w');

  var REPO = document.body.getAttribute('data-repo') || '';
  var WORKFLOW = document.body.getAttribute('data-workflow') || 'update-report.yml';
  var btn = document.getElementById('refresh-btn');
  var statusEl = document.getElementById('refresh-status');
  function setStatus(text){ if(statusEl) statusEl.textContent = text || ''; }
  function sleep(ms){ return new Promise(function(resolve){ setTimeout(resolve, ms); }); }
  function authHeaders(token){
    return {
      'Authorization': 'Bearer ' + token,
      'Accept': 'application/vnd.github+json',
      'X-GitHub-Api-Version': '2022-11-28'
    };
  }
  async function waitForRun(startedAt){
    for(var i = 0; i < 150; i++){
      await sleep(6000);
      var res = await fetch('https://api.github.com/repos/' + REPO + '/actions/workflows/' + WORKFLOW + '/runs?per_page=8');
      if(!res.ok) continue;
      var data = await res.json();
      var runs = data.workflow_runs || [];
      var run = runs.find(function(r){ return new Date(r.created_at).getTime() >= startedAt - 20000; });
      if(!run) { setStatus('در صف بروزرسانی...'); continue; }
      if(run.status !== 'completed'){ setStatus('در حال بروزرسانی گزارش...'); continue; }
      if(run.conclusion === 'success'){
        setStatus('بروزرسانی تمام شد. در حال بارگذاری...');
        location.replace(location.pathname + '?t=' + Date.now());
        return;
      }
      throw new Error('اجرای بروزرسانی ناموفق بود.');
    }
    throw new Error('بروزرسانی بیش از حد طول کشید. کمی بعد صفحه را تازه کنید.');
  }
  if(btn){
    btn.addEventListener('click', async function(){
      if(!REPO){ setStatus('مخزن گیت‌هاب مشخص نیست.'); return; }
      var token = localStorage.getItem('gh_workflow_token') || '';
      if(!token){
        token = (prompt('برای بروزرسانی، توکن گیت‌هاب را یک‌بار وارد کنید.\nدسترسی لازم: Actions روی همین مخزن.') || '').trim();
        if(!token) return;
        localStorage.setItem('gh_workflow_token', token);
      }
      btn.disabled = true;
      setStatus('درخواست بروزرسانی ارسال شد...');
      var startedAt = Date.now();
      try{
        var dispatch = await fetch('https://api.github.com/repos/' + REPO + '/actions/workflows/' + WORKFLOW + '/dispatches', {
          method: 'POST',
          headers: Object.assign({'Content-Type': 'application/json'}, authHeaders(token)),
          body: JSON.stringify({ref: 'main'})
        });
        if(dispatch.status === 401 || dispatch.status === 403){
          localStorage.removeItem('gh_workflow_token');
          throw new Error('توکن نامعتبر است. دوباره دکمه را بزنید و توکن درست را وارد کنید.');
        }
        if(dispatch.status !== 204){
          throw new Error('ارسال درخواست بروزرسانی انجام نشد.');
        }
        await waitForRun(startedAt);
      }catch(err){
        setStatus(err && err.message ? err.message : 'بروزرسانی انجام نشد.');
        btn.disabled = false;
      }
    });
  }
})();
"""

def _status_class(text):
    t = str(text or "")
    if any(x in t for x in ("در معامله", "تایید شد", "به هدف")):
        return "status-ok"
    if "انتظار" in t:
        return "status-wait"
    if any(x in t for x in ("حد ضرر", "باطل")):
        return "status-bad"
    if t in ("سیگنال", "مشکوک"):
        return "status-ok" if t == "سیگنال" else "status-wait"
    return "status-neutral"

def _df_to_table(df, table_id, status_cols=None):
    status_cols = set(status_cols or [])
    if df is None or df.empty:
        return '<div class="empty">موردی برای نمایش نیست.</div>'
    cols = list(df.columns)
    thead = "".join(f"<th>{htmllib.escape(str(c))}</th>" for c in cols)
    body = []
    for _, row in df.iterrows():
        search = " ".join(str(row[c]) for c in cols)
        tds = []
        for c in cols:
            val = row[c]
            if pd.isna(val):
                cell = "-"
            else:
                cell = htmllib.escape(str(val))
            if c in status_cols:
                cell = f'<span class="status {_status_class(val)}">{cell}</span>'
            tds.append(f"<td>{cell}</td>")
        body.append(f'<tr data-search="{htmllib.escape(search)}">{"".join(tds)}</tr>')
    return (f'<div class="table-wrap"><table class="data" id="{table_id}"><thead><tr>{thead}</tr></thead>'
            f'<tbody>{"".join(body)}</tbody></table></div>')

def build_html(res, charts, summ, ttt, stats, fails, stamp, charts_ok=True, sus=None, sus_charts=None, man=None):
    ld = stats["last_date"]
    first = [True]
    n_sig = 0 if res is None or res.empty else len(res)
    n_sus = 0 if sus is None or sus.empty else len(sus)
    n_man_d = 0 if not man or man.get("D") is None or man["D"].empty else len(man["D"])
    n_man_w = 0 if not man or man.get("W") is None or man["W"].empty else len(man["W"])
    ld_j = to_jalali(ld) if ld is not None else "-"
    ld_g = ld.date() if ld is not None else "-"
    stamp_j = to_jalali(pd.Timestamp(stamp))

    def chart_html(s, tf, d, g, info):
        try:
            h = make_chart(s, tf, d, g, info, first=first[0]); first[0] = False
            return f'<div class="chart-block">{h}</div>'
        except Exception as e:
            return f'<div class="alert">چارت {htmllib.escape(s)} ساخته نشد: {htmllib.escape(str(e))}</div>'

    p = [
        '<!doctype html><html dir="rtl" lang="fa"><head>',
        '<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">',
        f'<title>RSI Divergence · {stamp}</title>',
        '<link rel="preconnect" href="https://fonts.googleapis.com">',
        '<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>',
        '<link href="https://fonts.googleapis.com/css2?family=Vazirmatn:wght@400;500;600;700&display=swap" rel="stylesheet">',
        f'<style>{CSS}</style></head><body data-repo="{htmllib.escape(GITHUB_REPO)}" data-workflow="{htmllib.escape(GITHUB_WORKFLOW)}">',
        '<div class="topbar"><div class="topbar-inner">',
        '<div class="brand"><strong>RSI Divergence Screener</strong>',
        f'<span>بورس ایران · گزارش {stamp_j}</span></div>',
        '<nav class="nav">',
        '<a href="#signals">سیگنال‌ها</a>',
        '<a href="#suspects">مشکوک</a>',
        '<a href="#manual-d">دستی روزانه</a>',
        '<a href="#manual-w">دستی هفتگی</a>',
        '<a href="#rules">قواعد</a>',
        '<button type="button" class="refresh-btn" id="refresh-btn">بروزرسانی</button>',
        '<span class="refresh-status" id="refresh-status"></span>',
        '</nav></div></div>',
        '<div class="wrap">',
        '<header class="hero">',
        '<div class="kicker"><i></i>اسکرینر واگرایی مثبت RSI</div>',
        '<h1>مرور سریع فرصت‌های آماده بررسی</h1>',
        '<p>سیگنال‌های تازه، موارد نزدیک به سیگنال، و فهرست نامزدهای دستی در یک نگاه. '
        'برای هر ردیف، ستون چشم‌انداز می‌گوید تقریباً چند روز صبر کنید، با چه احتمالی، و چه بازده‌ای انتظار می‌رود '
        '(بر اساس آمار تاریخی همان تایم‌فریم).</p>',
        '<div class="meta">',
        f'<span class="pill"><span class="dot"></span>اجرا: <b>{stamp_j}</b> ({stamp})</span>',
        f'<span class="pill"><span class="dot"></span>آخرین داده: <b>{ld_j}</b> ({ld_g})</span>',
        f'<span class="pill {"warn" if fails else ""}"><span class="dot"></span>دانلود ناموفق: <b>{len(fails)}</b></span>',
        '</div>',
        '<div class="metrics">',
        f'<div class="metric"><div class="label">نمادهای بررسی‌شده</div><div class="value">{stats["ok"]}<span style="font-size:13px;color:var(--muted);font-weight:500"> / {stats["total"]}</span></div></div>',
        f'<div class="metric"><div class="label">سیگنال جدید</div><div class="value">{n_sig}</div></div>',
        f'<div class="metric"><div class="label">موارد مشکوک</div><div class="value">{n_sus}</div></div>',
        f'<div class="metric"><div class="label">حذف‌شده / کم‌نقد</div><div class="value">{stats["stale"] + stats["no_data"] + stats["illiquid"]}</div></div>',
        '</div></header>',
    ]

    if fails:
        p.append('<div class="alert">دانلود ناموفق: ' + htmllib.escape("، ".join(fails[:60])) +
                 (" ..." if len(fails) > 60 else "") + "</div>")

    # signals
    p.append('<section class="section" id="signals"><div class="section-head"><div>')
    p.append('<h2>سیگنال‌های جدید</h2><p>واگرایی مثبت تایید‌شده در بازه اخیر؛ وضعیت ورود و سطوح ریسک کنار هم آمده است.</p>')
    p.append(f'</div><span class="count">{n_sig}</span></div>')
    if n_sig:
        p.append('<div class="toolbar"><input class="search" id="q-signals" type="search" placeholder="جست‌وجوی نماد، وضعیت یا تایم‌فریم..."></div>')
        df = res.sort_values(["وضعیت", "تایم‌فریم"])
        p.append('<div class="panel"><div class="panel-body">')
        p.append(_df_to_table(df, "tbl-signals", status_cols={"وضعیت"}))
        p.append('</div></div>')
        if charts_ok and charts:
            p.append('<div class="section-head" style="margin-top:22px"><div><h2>چارت سیگنال‌ها</h2>')
            p.append('<p>کف‌ها، RSI و سطوح ورود روی همان بازه‌ای که سیگنال شکل گرفته.</p></div></div>')
            for item in charts:
                p.append(chart_html(*item))
        elif not charts_ok:
            p.append('<div class="alert">برای دیدن چارت‌ها plotly را نصب کنید: pip install plotly</div>')
    else:
        p.append('<div class="empty">امروز سیگنال جدیدی پیدا نشد.</div>')
    p.append('</section>')

    # suspects
    if sus is not None and CFG["suspect_enabled"]:
        p.append('<section class="section" id="suspects"><div class="section-head"><div>')
        p.append('<h2>موارد مشکوک</h2>')
        p.append('<p>هنوز سیگنال قطعی نیستند؛ برای رصد نزدیک به نقطه تایید یا کمی خارج از آستانه RSI نگه داشته شده‌اند.</p>')
        p.append(f'</div><span class="count">{n_sus}</span></div>')
        p.append('<div class="panel"><div class="panel-body">')
        p.append(f'<p class="note">«در حال شکل‌گیری»: کف دوم هنوز تایید نشده (تا {CFG["pivot_right"]["D"]} کندل بعد). '
                 f'«RSI کمی بالای آستانه»: واگرایی کامل با RSI بین {CFG["rsi_level"]:.0f} و {CFG["suspect_rsi_max"]:.0f}.</p>')
        if n_sus:
            p.append('<div class="toolbar"><input class="search" id="q-suspects" type="search" placeholder="جست‌وجوی نماد یا نوع مورد مشکوک..."></div>')
            order = {"در حال شکل‌گیری (زودهنگام)": 0, "RSI کمی بالای آستانه": 1}
            s2 = sus.assign(_o=sus["نوع"].map(order)).sort_values(["_o", "RSI کف دوم"]).drop(columns=["_o"])
            p.append(_df_to_table(s2, "tbl-suspects", status_cols={"نوع"}))
        else:
            p.append('<div class="empty">مورد مشکوکی ثبت نشد.</div>')
        p.append('</div></div>')
        if n_sus and charts_ok and CFG["suspect_charts"] and sus_charts:
            p.append('<div class="section-head" style="margin-top:22px"><div><h2>چارت موارد مشکوک</h2>')
            p.append('<p>حداکثر چند مورد اول برای بررسی سریع نمایش داده می‌شود.</p></div></div>')
            for item in sus_charts[:CFG["suspect_max_charts"]]:
                p.append(chart_html(*item))
            if len(sus_charts) > CFG["suspect_max_charts"]:
                p.append(f'<div class="alert">فقط {CFG["suspect_max_charts"]} چارت اول نشان داده شد.</div>')
        p.append('</section>')

    # manual
    if man is not None and CFG["manual_enabled"]:
        for tf, sid, title, note, qid, tid, cnt in (
            ("D", "manual-d", "بررسی دستی · روزانه",
             f"نمادهایی که RSI روزانه ({CFG['rsi_len']['D']}) آخرین کندل زیر {CFG['rsi_level']:.0f} است.",
             "q-manual-d", "tbl-manual-d", n_man_d),
            ("W", "manual-w", "بررسی دستی · هفتگی",
             f"نمادهایی که RSI هفتگی ({CFG['rsi_len']['W']}) زیر {CFG['rsi_level']:.0f} است؛ کندل هفته جاری اگر ناتمام باشد هم حساب می‌شود.",
             "q-manual-w", "tbl-manual-w", n_man_w),
        ):
            p.append(f'<section class="section" id="{sid}"><div class="section-head"><div>')
            p.append(f'<h2>{title}</h2><p>{note} این فهرست سیگنال نیست؛ برای مرور چشمی است.</p>')
            p.append(f'</div><span class="count">{cnt}</span></div>')
            p.append('<div class="panel"><div class="panel-body">')
            dfm = man.get(tf)
            if cnt:
                p.append(f'<div class="toolbar"><input class="search" id="{qid}" type="search" placeholder="جست‌وجوی نماد..."></div>')
                p.append(_df_to_table(dfm.sort_values("RSI"), tid, status_cols={"وضعیت در اسکنر", "مقایسه با کف قبلی"}))
            else:
                p.append('<div class="empty">موردی نبود.</div>')
            p.append('</div></div></section>')

    p.append('<section class="section" id="rules"><details class="details"><summary><span>قواعد اسکرینر</span><span style="color:var(--muted);font-weight:500;font-size:12px">باز کردن</span></summary>')
    p.append('<div class="rules"><ul>')
    p.append(f'<li>قیمت مبنا: {_pc()} (تعدیل‌شده)</li>')
    p.append(f'<li>پیوت: کمترین قیمت در {CFG["pivot_left"]["D"]} کندل قبل و {CFG["pivot_right"]["D"]} کندل بعد</li>')
    p.append(f'<li>RSI روزانه {CFG["rsi_len"]["D"]} / هفتگی {CFG["rsi_len"]["W"]} · هر دو کف زیر {CFG["rsi_level"]:.0f}</li>')
    p.append('<li>شرط واگرایی: قیمت LL و RSI HL</li>')
    p.append('<li>ورود: بعد از اولین کندل صعودی تاییدی</li>')
    p.append(f'<li>اهداف نمایشی: {CFG["tp1"]*100:.0f}٪ و {CFG["tp2"]*100:.0f}٪ · حد ضرر {CFG["sl"]*100:.0f}٪</li>')
    if CFG.get("show_expectancy", True):
        p.append('<li>چشم‌انداز هر ردیف: میانگین روز نگهداری، احتمال موفقیت و بازده مورد انتظار از آمار تاریخی ۵ سالهٔ همان تایم‌فریم '
                 '(پیش‌بینی قطعی نیست).</li>')
    p.append('</ul></div></details></section>')

    p.append('<div class="footer">این ابزار صرفاً تحلیلی است و توصیه سرمایه‌گذاری نیست. نتایج گذشته تضمینی برای آینده نیست.</div>')
    p.append(f'</div><script>{JS}</script></body></html>')
    return "".join(p)

def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", nargs="*")
    ap.add_argument("--refresh", action="store_true", help="دانلود اجباری همه نمادها (دیتابیس را نادیده می‌گیرد)")
    ap.add_argument("--force-scan", action="store_true", help="اسکن اجباری همه نمادها (کش آنالیز را نادیده می‌گیرد)")
    ap.add_argument("--no-download", action="store_true")
    ap.add_argument("--no-expectancy", action="store_true", help="ستون چشم‌انداز انتظار (روز/احتمال/سود) را نشان نده")
    ap.add_argument("--no-browser", action="store_true", help="گزارش را در مرورگر باز نکن")
    a, _ = ap.parse_known_args(argv)
    if a.no_expectancy:
        CFG["show_expectancy"] = False
    if a.no_browser:
        CFG["open_browser"] = False
    stamp = dt.date.today().isoformat()
    os.makedirs(CFG["out_dir"], exist_ok=True)
    charts_ok = ensure_plotly()
    fails = []
    t0 = time.time()
    if a.no_download:
        syms = a.symbols or list_cached_symbols()
    else:
        syms = a.symbols or get_symbol_list()
        fails = update_data(syms, refresh=a.refresh)
    log("[analyze] scanning...")
    res, charts, tr, summ, ttt, stats, sus, sus_charts, man = analyze(syms, force=a.force_scan)
    html = build_html(res, charts, summ, ttt, stats, fails, stamp, charts_ok, sus, sus_charts, man)
    # خروجی رسمی اسکرینر (اسم ثابت)
    path = os.path.join(CFG["out_dir"], "report.html")
    with open(path, "w", encoding="utf-8") as f:
        f.write(html)
    # آرشیو روزانه
    with open(os.path.join(CFG["out_dir"], f"report_{stamp}.html"), "w", encoding="utf-8") as f:
        f.write(html)
    if len(res): res.to_csv(os.path.join(CFG["out_dir"], f"signals_{stamp}.csv"), index=False, encoding="utf-8-sig")
    if len(sus): sus.to_csv(os.path.join(CFG["out_dir"], f"suspects_{stamp}.csv"), index=False, encoding="utf-8-sig")
    for tf, name in (("D", "daily"), ("W", "weekly")):
        if man[tf] is not None and len(man[tf]):
            man[tf].sort_values("RSI").to_csv(os.path.join(CFG["out_dir"], f"manual_{name}_{stamp}.csv"), index=False, encoding="utf-8-sig")
    elapsed = time.time() - t0
    log(f"[done] signals: {len(res)} | suspects: {len(sus)} | manual daily: {len(man['D'])} | "
        f"manual weekly: {len(man['W'])} | symbols ok: {stats['ok']}/{stats['total']} | "
        f"rescan: {stats.get('rescan', '?')} | cache: {stats.get('from_cache', '?')} | "
        f"last data: {stats['last_date']} | {elapsed:.1f}s")
    log(f"[official] {path}")
    if CFG["open_browser"]:
        webbrowser.open("file:///" + path.replace("\\", "/"))

if __name__ == "__main__":
    main()
