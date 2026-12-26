import os, tempfile, time, traceback, borsapy as bp, numpy as np, pandas as pd, yaml
from tarih_ayar import secili_tarihleri_bul

DATES_CSV, YAML_PATH, OUT_XLSX = "data/dates.csv", "data/indicators.yaml", "hisse.xlsx"
PRICE_SHEETS = ["Kapanış", "Yüksek", "Düşük", "Hacim(Lot)"]

def num(v):
    if v is None or pd.isna(v): return None
    if isinstance(v, (int, float, np.number)): return float(v)
    t = str(v).strip()
    if not t or t.lower() in {"nan", "none", "<na>"}: return None
    if "," in t and "." in t: t = t.replace(".", "").replace(",", ".") if t.rfind(",") > t.rfind(".") else t.replace(",", "")
    elif "," in t: t = t.replace(",", ".")
    elif "." in t and len(t.split(".")[-1]) > 2: t = t.replace(".", "")
    try: return float(t)
    except Exception: return None

def clean_series(s):
    if s is None: return pd.Series(dtype=float)
    return s.astype(str).str.replace(r"[^\d,.-]", "", regex=True).map(num).pipe(pd.to_numeric, errors="coerce")

def sheet_name(name, used):
    base = "".join(c for c in str(name) if c not in r'[]:*?/\\').strip()[:31] or "Sheet"
    out, i = base, 2
    while out in used:
        out = f"{base[:31-len(f'_{i}')]}_{i}"; i += 1
    used.add(out); return out

def fetch_hist(hisse, start_dt, end_dt, retries=3, delay=1.5):
    for a in range(1, retries + 1):
        try:
            hist = bp.Ticker(hisse).history(start=start_dt, end=end_dt, interval="1d")
            if hist is None or hist.empty: hist = bp.Ticker(hisse).history(period="max", interval="1d")
            if hist is None or hist.empty: return []
            df_h = hist.copy(); df_h.index = pd.to_datetime(df_h.index, errors="coerce")
            df_h = df_h[df_h.index.notna()].copy()
            if getattr(df_h.index, "tz", None) is not None: df_h.index = df_h.index.tz_localize(None)
            idx_n = df_h.index.normalize()
            df_h = df_h[(idx_n >= pd.Timestamp(start_dt).normalize()) & (idx_n <= pd.Timestamp(end_dt).normalize())]
            cols = {str(c).lower(): c for c in df_h.columns}
            if not cols.get("close"): return []
            rows = []
            for dt_i, r in df_h.iterrows():
                kap = num(r[cols["close"]])
                if kap is None: continue
                vol = num(r[cols["volume"]]) if cols.get("volume") else 0
                rows.append({"Tarih": dt_i.normalize(), "Hisse": hisse, "Kapanış": kap, "Yüksek": num(r[cols["high"]]) if cols.get("high") else kap, "Düşük": num(r[cols["low"]]) if cols.get("low") else kap, "Hacim(Lot)": 0 if vol is None or pd.isna(vol) else int(round(vol))})
            return rows
        except Exception:
            if a < retries: time.sleep(delay * a)
    return []

def pivot_prices(df, col, takip, dates_sorted):
    syms, asc = sorted(set(takip)), sorted(dates_sorted)
    if df.empty: return pd.DataFrame(index=asc, columns=syms).sort_index(ascending=False)
    d = df.copy(); d["Tarih"] = pd.to_datetime(d["Tarih"], errors="coerce").dt.normalize()
    d = d[d["Tarih"].isin(asc) & d["Hisse"].isin(syms)].dropna(subset=["Tarih", "Hisse", col])
    d[col] = d[col].map(num)
    p = d.pivot_table(index="Tarih", columns="Hisse", values=col, aggfunc="first").reindex(index=asc, columns=syms).ffill()
    return p.sort_index(ascending=False).sort_index(axis=1)

def ema_sma(s, n):
    s = pd.to_numeric(s, errors="coerce"); v = s.dropna()
    if len(v) < n: return pd.Series(index=s.index, dtype=float)
    out = pd.Series(index=s.index, dtype=float); prev = v.iloc[:n].mean(); out.loc[v.index[n - 1]] = prev; a = 2 / (n + 1)
    for i in v.index[n:]: prev = a * v.loc[i] + (1 - a) * prev; out.loc[i] = prev
    return out

def calc_ind(df, defs):
    rnd = lambda x: None if pd.isna(x) else round(float(x), 2)
    res = {}
    for t in defs:
        k, p, o = t["kind"], t.get("params") or {}, t["output"]
        try:
            if k == "ema": res[o] = ema_sma(df["close"], p.get("length", 20)).map(rnd)
            elif k == "rsi":
                d = pd.to_numeric(df["close"], errors="coerce").diff(); n = p.get("length", 14)
                ag = d.clip(lower=0).ewm(alpha=1/n, adjust=False, min_periods=n).mean()
                al = (-d.clip(upper=0)).ewm(alpha=1/n, adjust=False, min_periods=n).mean()
                res[o] = (100 - 100 / (1 + ag / al)).map(rnd)
            elif k == "macd":
                m = ema_sma(df["close"], p.get("fast", 12)) - ema_sma(df["close"], p.get("slow", 26))
                sig = m.ewm(span=p.get("signal", 9), adjust=False, min_periods=p.get("signal", 9)).mean()
                for s_k, d in (o or {}).items(): res[d] = {"MACD": m, "SIGNAL": sig, "HIST": m - sig}[s_k].map(rnd)
            elif k == "bollinger":
                s = pd.to_numeric(df["close"], errors="coerce"); n, mult = p.get("length", 20), p.get("mult", 2)
                ma, std = s.rolling(n, min_periods=n).mean(), s.rolling(n, min_periods=n).std(ddof=0)
                bb = {"UPPER": ma + mult * std, "MIDDLE": ma, "LOWER": ma - mult * std}
                if isinstance(o, dict):
                    for s_k, d in o.items():
                        if s_k in bb: res[d] = bb[s_k].map(rnd)
                elif o: res[o] = bb["MIDDLE"].map(rnd)
            elif k == "diosc":
                h, l, c = [pd.to_numeric(df[x], errors="coerce") for x in ("high", "low", "close")]; n = p.get("length", 14)
                up, dn = h.diff(), -l.diff()
                tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1).ewm(alpha=1/n, adjust=False, min_periods=n).mean()
                pk = 100 * pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=h.index).ewm(alpha=1/n, adjust=False, min_periods=n).mean() / tr
                mk = 100 * pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=
