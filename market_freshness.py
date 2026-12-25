"""
Shared freshness rules for the main dashboard (bk_market_dashboard.py) and AI Pulse
(scripts/fetch_ai_pulse.py). One copy of each rule:

  last_completed_nyse_session(now_utc)  latest NYSE session whose close has passed
  session_close_utc(date)               that session's close in UTC (early closes included)
  gap_* helpers + GAP_* constants       latest-bar gap repair (Yahoo bars with close = null)
  close_coverage(real_notna, as_of)     (n_with_close, n_cols) on a date
  fresh_rule(...)                       the fresh flag: last session AND >= GAP_FRESH_MIN coverage

The NYSE calendar comes from pandas_market_calendars; without it a weekday fallback
(21:00 UTC close, no holidays or early closes) is used.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import yfinance as yf

# ── Latest-bar gap repair (used by bk_market_dashboard.download() and scripts/fetch_ai_pulse.py) ──
# Yahoo sometimes returns a daily bar with close = null for a few tickers while the chart
# metadata already holds the official close; _yf_download_safe() drops the null, so the
# cache keeps NaN on that date and the ticker is carried forward from the day before.
GAP_LOOKBACK_DAYS         = 5     # check the last N cache dates
GAP_MIN_COVERAGE          = 0.80  # a date is checked only if at least this share of price columns has a value
GAP_MAX_JUMP              = 0.25  # metadata fallback: reject if |price / previous cached close - 1| is above this
GAP_FRESH_MIN             = 0.95  # market_pulse.json: fresh=false if fewer price columns have a close on price_as_of_date
GAP_FALLBACK_MIN_UTC_HOUR = 20    # metadata fallback: regularMarketTime must be on date D at/after this hour UTC


# ── NYSE session ──────────────────────────────────────────────────────────────

def last_completed_nyse_session(now_utc=None):
    """Date of the latest NYSE session whose close is at or before now (UTC)."""
    import datetime as _dt
    now_utc = now_utc or _dt.datetime.utcnow()
    try:
        import pandas_market_calendars as _mcal
        _today = now_utc.date()
        _sched = _mcal.get_calendar("NYSE").schedule(
            start_date=str(_today - _dt.timedelta(days=14)),
            end_date=str(_today),
        )
        for _sess in reversed(_sched.index):
            _mc = _sched.loc[_sess, "market_close"].to_pydatetime()
            _mc = _mc.replace(tzinfo=None) if _mc.tzinfo else _mc
            if now_utc >= _mc:
                return _sess.date()
    except Exception:
        pass
    # Weekday fallback (no holiday knowledge): 21:00 UTC approximates the close.
    _cand = now_utc.date()
    if now_utc.hour < 21:
        _cand -= _dt.timedelta(days=1)
    while _cand.weekday() >= 5:
        _cand -= _dt.timedelta(days=1)
    return _cand


def session_close_utc(session_date) -> pd.Timestamp:
    """NYSE close of session_date as a UTC Timestamp (18:00Z on early-close days in
    winter). Fallback without the calendar, or for a non-session date: 21:00Z that day."""
    d = pd.Timestamp(session_date).normalize()
    try:
        import pandas_market_calendars as _mcal
        _sched = _mcal.get_calendar("NYSE").schedule(start_date=str(d.date()), end_date=str(d.date()))
        if len(_sched):
            mc = pd.Timestamp(_sched["market_close"].iloc[0])
            return mc.tz_localize("UTC") if mc.tz is None else mc.tz_convert("UTC")
    except Exception:
        pass
    return (d + pd.Timedelta(hours=21)).tz_localize("UTC")


def fresh_rule(price_as_of_date, latest_session, n_with_close, n_total) -> bool:
    """True only if price_as_of_date is the latest completed session AND at least
    GAP_FRESH_MIN of n_total names have a close on it. n_total None/0 skips the coverage test."""
    if str(price_as_of_date) != str(latest_session):
        return False
    if n_total and n_with_close < GAP_FRESH_MIN * n_total:
        return False
    return True


# ── Latest-bar gap repair ─────────────────────────────────────────────────────

def gap_fetch(ticker: str) -> tuple:
    """(history, metadata) for one ticker from Yahoo: history(period="10d") with a naive
    date index (Close, Volume) and the chart metadata of that request. Either is None on
    failure. Never raises."""
    hist, meta = None, None
    try:
        tk = yf.Ticker(ticker)
        h = tk.history(period="10d", auto_adjust=True)
        if h is not None and len(h) > 0:
            if h.index.tz is not None:
                h.index = h.index.tz_localize(None)
            h.index = h.index.normalize()
            hist = h
        try:
            meta = tk.get_history_metadata()
        except Exception:
            meta = getattr(tk, "history_metadata", None)
    except Exception as e:
        print(f"[Gap Repair] {ticker}: fetch failed: {e}")
    return hist, meta


def gap_meta_time(meta: dict):
    """regularMarketTime from chart metadata as a UTC Timestamp, or None."""
    mt = (meta or {}).get("regularMarketTime")
    if mt is None:
        return None
    try:
        if isinstance(mt, (int, float, np.integer, np.floating)):
            return pd.Timestamp(int(mt), unit="s", tz="UTC")
        ts = pd.Timestamp(mt)
        return ts.tz_localize("UTC") if ts.tz is None else ts.tz_convert("UTC")
    except Exception:
        return None


def gap_repair(df: pd.DataFrame, cols: list, now_utc: pd.Timestamp, fetch=None) -> tuple:
    """Fill latest-bar holes in a calendar-daily price cache.

    Dates checked: the last GAP_LOOKBACK_DAYS index dates D with D < today (UTC), or
    D == today only if now_utc is past D 22:00Z. A date is used only if at least
    GAP_MIN_COVERAGE of `cols` have a value on D (else holiday/partial, skipped); then each
    column NaN on D is a gap candidate. Per candidate: (a) history(period="10d") close on D
    if non-null; else (b) metadata regularMarketPrice, only if regularMarketTime is on
    calendar date D at/after GAP_FALLBACK_MIN_UTC_HOUR UTC, price > 0 and within
    GAP_MAX_JUMP of the previous cached close; else the cell stays NaN.
    Only NaN cells on D are written; nothing else changes. `fetch(ticker)` returns
    (history, metadata) and is called at most once per ticker (default: gap_fetch).
    Returns (new_df, report, hist_by_ticker). Does not modify `df`."""
    fetch = fetch or gap_fetch
    new = df.copy()
    rep = {"checked": [], "skipped": [], "by_history": [], "by_meta": [], "left": []}
    cache = {}
    cols = [c for c in cols if c in df.columns]
    if not cols or len(df) == 0:
        return new, rep, {}
    now_utc = pd.Timestamp(now_utc)
    now_utc = now_utc.tz_localize("UTC") if now_utc.tz is None else now_utc.tz_convert("UTC")
    today = now_utc.tz_localize(None).normalize()
    for D in df.index[-GAP_LOOKBACK_DAYS:]:
        D = pd.Timestamp(D)
        Dn = D.normalize()
        if Dn > today or (Dn == today and now_utc.tz_localize(None) <= Dn + pd.Timedelta(hours=22)):
            rep["skipped"].append((D, "session not closed"))
            continue
        row = df.loc[D, cols]
        n_ok = int(row.notna().sum())
        if n_ok < GAP_MIN_COVERAGE * len(cols):
            rep["skipped"].append((D, f"coverage {n_ok}/{len(cols)}"))
            continue
        gaps = [c for c in cols if pd.isna(row[c])]
        rep["checked"].append((D, n_ok, len(cols), gaps))
        for t in gaps:
            if t not in cache:
                cache[t] = fetch(t)
            hist, meta = cache[t]
            # (a) the real bar from a fresh history request
            v = None
            if hist is not None and "Close" in hist.columns:
                hs = hist["Close"]
                hs = hs[hs.index.normalize() == Dn].dropna()
                if len(hs) and np.isfinite(float(hs.iloc[-1])) and float(hs.iloc[-1]) > 0:
                    v = float(hs.iloc[-1])
            if v is not None:
                new.loc[D, t] = v
                rep["by_history"].append((D, t, v))
                continue
            # (b) chart metadata, strictly gated
            price = (meta or {}).get("regularMarketPrice")
            ts = gap_meta_time(meta)
            prev = df[t][df.index < D].dropna()
            prev_v = float(prev.iloc[-1]) if len(prev) else None
            why = None
            try:
                price = float(price) if price is not None else None
            except (TypeError, ValueError):
                price = None
            if price is None or not np.isfinite(price) or price <= 0:
                why = "no metadata price"
            elif ts is None:
                why = "no regularMarketTime"
            elif ts.tz_localize(None).normalize() != Dn:
                why = f"regularMarketTime {ts:%Y-%m-%d %H:%MZ} not on {Dn.date()}"
            elif ts.hour < GAP_FALLBACK_MIN_UTC_HOUR:
                why = f"regularMarketTime {ts:%H:%MZ} before {GAP_FALLBACK_MIN_UTC_HOUR}:00Z"
            elif prev_v is None or prev_v <= 0:
                why = "no previous cached close"
            elif abs(price / prev_v - 1.0) > GAP_MAX_JUMP:
                why = f"jump {price / prev_v - 1.0:+.1%} vs previous close {prev_v:g}"
            if why is None:
                new.loc[D, t] = price
                rep["by_meta"].append((D, t, price))
            else:
                rep["left"].append((D, t, why))
    hist_by_ticker = {t: h for t, (h, _m) in cache.items() if h is not None}
    return new, rep, hist_by_ticker


def gap_repair_print(rep: dict) -> None:
    """Print the [Gap Repair] report (ASCII only)."""
    chk = ", ".join(f"{d.date()} ({n}/{c})" for d, n, c, _g in rep["checked"]) or "none"
    skp = ", ".join(f"{d.date()} ({w})" for d, w in rep["skipped"]) or "none"
    print(f"[Gap Repair] dates checked: {chk} | skipped: {skp}")
    n_gap = sum(len(g) for *_x, g in rep["checked"])
    print(f"[Gap Repair] gaps: {n_gap} | repaired by history: {len(rep['by_history'])} | "
          f"by metadata: {len(rep['by_meta'])} | left NaN: {len(rep['left'])}")
    for d, t, v in rep["by_history"]:
        print(f"[Gap Repair]   {d.date()} {t:10s} {v:.4f}  (history)")
    for d, t, v in rep["by_meta"]:
        print(f"[Gap Repair]   {d.date()} {t:10s} {v:.4f}  (metadata fallback)")
    for d, t, why in rep["left"]:
        print(f"[Gap Repair]   {d.date()} {t:10s} left NaN -- {why}")


def gap_repair_volumes(vols: pd.DataFrame, gaps: list, hist_by_ticker: dict) -> tuple:
    """Fill volume cells only for (date, ticker) pairs that were price-gap candidates AND are
    NaN in the volume cache, from the Volume column of the same history request (no metadata
    fallback for volumes). Returns (new_vols, filled [(D, t, v)], found [(D, t)])."""
    new = vols.copy()
    filled, found = [], []
    for D, t in gaps:
        if D not in vols.index or t not in vols.columns or not pd.isna(vols.loc[D, t]):
            continue
        found.append((D, t))
        h = hist_by_ticker.get(t)
        if h is None or "Volume" not in h.columns:
            continue
        hs = h["Volume"]
        hs = hs[hs.index.normalize() == pd.Timestamp(D).normalize()].dropna()
        if len(hs):
            new.loc[D, t] = float(hs.iloc[-1])
            filled.append((D, t, float(hs.iloc[-1])))
    return new, filled, found


def close_coverage(real_notna: pd.DataFrame, as_of) -> tuple:
    """(n_with_close, n_cols) on as_of in a boolean not-NaN frame of the raw cache."""
    if real_notna is None or as_of not in real_notna.index or len(real_notna.columns) == 0:
        return None, None
    return int(real_notna.loc[as_of].sum()), int(len(real_notna.columns))
