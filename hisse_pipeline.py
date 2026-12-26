import os, tempfile, time, traceback, borsapy as bp, numpy as np, pandas as pd, yaml
from tarih_ayar import secili_tarihleri_bul

DATES_CSV, YAML_PATH, OUT_XLSX = "data/dates.csv", "data/indicators.yaml", "hisse.xlsx"
PRICE_SHEETS = ["Kapanış", "Yüksek", "Düşük", "Hacim(Lot)"]


def num(v):
    if v is None or pd.isna(v):
        return None
    if isinstance(v, (int, float, np.number)):
        return float(v)
    t = str(v).strip()
    if not t or t.lower() in {"nan", "none", "<na>"}:
        return None
    if "," in t and "." in t:
        t = t.replace(".", "").replace(",", ".") if t.rfind(",") > t.rfind(".") else t.replace(",", "")
    elif "," in t:
        t = t.replace(",", ".")
    elif "." in t and len(t.split(".")[-1]) > 2:
        t = t.replace(".", "")
    try:
        return float(t)
    except Exception:
        return None


def clean_series(s):
    if s is None:
        return pd.Series(dtype=float)
    return s.astype(str).str.replace(r"[^\d,.-]", "", regex=True).map(num).pipe(pd.to_numeric, errors="coerce")


def sheet_name(name, used):
    base = "".join(c for c in str(name) if c not in r'[]:*?/\\').strip()[:31] or "Sheet"
    out, i = base, 2
    while out in used:
        out = f"{base[:31 - len(f'_{i}')]}_{i}"
        i += 1
    used.add(out)
    return out


def fetch_hist(hisse, start_dt, end_dt, retries=3, delay=1.5):
    for a in range(1, retries + 1):
        try:
            hist = bp.Ticker(hisse).history(start=start_dt, end=end_dt, interval="1d")
            if hist is None or hist.empty:
                hist = bp.Ticker(hisse).history(period="max", interval="1d")
            if hist is None or hist.empty:
                return []
            df_h = hist.copy()
            df_h.index = pd.to_datetime(df_h.index, errors="coerce")
            df_h = df_h[df_h.index.notna()].copy()
            if getattr(df_h.index, "tz", None) is not None:
                df_h.index = df_h.index.tz_localize(None)
            idx_n = df_h.index.normalize()
            df_h = df_h[
                (idx_n >= pd.Timestamp(start_dt).normalize())
                & (idx_n <= pd.Timestamp(end_dt).normalize())
            ]
            cols = {str(c).lower(): c for c in df_h.columns}
            if not cols.get("close"):
                return []
            rows = []
            for dt_i, r in df_h.iterrows():
                kap = num(r[cols["close"]])
                if kap is None:
                    continue
                vol = num(r[cols["volume"]]) if cols.get("volume") else 0
                rows.append({
                    "Tarih": dt_i.normalize(),
                    "Hisse": hisse,
                    "Kapanış": kap,
                    "Yüksek": num(r[cols["high"]]) if cols.get("high") else kap,
                    "Düşük": num(r[cols["low"]]) if cols.get("low") else kap,
                    "Hacim(Lot)": 0 if vol is None or pd.isna(vol) else int(round(vol)),
                })
            return rows
        except Exception:
            if a < retries:
                time.sleep(delay * a)
    return []


def pivot_prices(df, col, takip, dates_sorted):
    syms, asc = sorted(set(takip)), sorted(dates_sorted)
    if df.empty:
        return pd.DataFrame(index=asc, columns=syms).sort_index(ascending=False)
    d = df.copy()
    d["Tarih"] = pd.to_datetime(d["Tarih"], errors="coerce").dt.normalize()
    d = d[d["Tarih"].isin(asc) & d["Hisse"].isin(syms)].dropna(subset=["Tarih", "Hisse", col])
    d[col] = d[col].map(num)
    p = (
        d.pivot_table(index="Tarih", columns="Hisse", values=col, aggfunc="first")
        .reindex(index=asc, columns=syms)
        .ffill()
    )
    return p.sort_index(ascending=False).sort_index(axis=1)


def ema_sma(s, n):
    s = pd.to_numeric(s, errors="coerce")
    v = s.dropna()
    if len(v) < n:
        return pd.Series(index=s.index, dtype=float)
    out = pd.Series(index=s.index, dtype=float)
    prev = v.iloc[:n].mean()
    out.loc[v.index[n - 1]] = prev
    a = 2 / (n + 1)
    for i in v.index[n:]:
        prev = a * v.loc[i] + (1 - a) * prev
        out.loc[i] = prev
    return out


def calc_ind(df, defs):
    rnd = lambda x: None if pd.isna(x) else round(float(x), 2)
    res = {}
    for t in defs:
        k, p, o = t["kind"], t.get("params") or {}, t["output"]
        try:
            if k == "ema":
                res[o] = ema_sma(df["close"], p.get("length", 20)).map(rnd)
            elif k == "rsi":
                d = pd.to_numeric(df["close"], errors="coerce").diff()
                n = p.get("length", 14)
                ag = d.clip(lower=0).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
                al = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False, min_periods=n).mean()
                res[o] = (100 - 100 / (1 + ag / al)).map(rnd)
            elif k == "macd":
                m = ema_sma(df["close"], p.get("fast", 12)) - ema_sma(df["close"], p.get("slow", 26))
                sig = m.ewm(span=p.get("signal", 9), adjust=False, min_periods=p.get("signal", 9)).mean()
                for s_k, d in (o or {}).items():
                    res[d] = {"MACD": m, "SIGNAL": sig, "HIST": m - sig}[s_k].map(rnd)
            elif k == "bollinger":
                s = pd.to_numeric(df["close"], errors="coerce")
                n, mult = p.get("length", 20), p.get("mult", 2)
                ma, std = s.rolling(n, min_periods=n).mean(), s.rolling(n, min_periods=n).std(ddof=0)
                bb = {"UPPER": ma + mult * std, "MIDDLE": ma, "LOWER": ma - mult * std}
                if isinstance(o, dict):
                    for s_k, d in o.items():
                        if s_k in bb:
                            res[d] = bb[s_k].map(rnd)
                elif o:
                    res[o] = bb["MIDDLE"].map(rnd)
            elif k == "diosc":
                h, l, c = [pd.to_numeric(df[x], errors="coerce") for x in ("high", "low", "close")]
                n = p.get("length", 14)
                up, dn = h.diff(), -l.diff()
                tr = (
                    pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1)
                    .max(axis=1)
                    .ewm(alpha=1 / n, adjust=False, min_periods=n)
                    .mean()
                )
                pk = (
                    100
                    * pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=h.index)
                    .ewm(alpha=1 / n, adjust=False, min_periods=n)
                    .mean()
                    / tr
                )
                mk = (
                    100
                    * pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=h.index)
                    .ewm(alpha=1 / n, adjust=False, min_periods=n)
                    .mean()
                    / tr
                )
                res[o] = (pk - mk).map(rnd)
            elif k == "hacim_sma":
                n = p.get("length", 20)
                res[o] = pd.to_numeric(df["volume"], errors="coerce").rolling(n, min_periods=n).mean().map(rnd)
        except Exception:
            for d in (o.values() if isinstance(o, dict) else [o]):
                res[d] = pd.Series(index=df.index, dtype=float)
    return res


def load_defs(path=YAML_PATH):
    defs = yaml.safe_load(open(path, encoding="utf-8"))["indikatorler"] if os.path.exists(path) else []
    seen = {(t.get("kind"), tuple(sorted((t.get("params") or {}).items())), str(t.get("output"))) for t in defs}
    for item in [
        {"kind": "hacim_sma", "params": {"length": 20}, "output": "Hacim20"},
        {"kind": "hacim_sma", "params": {"length": 50}, "output": "Hacim50"},
    ]:
        key = (item["kind"], tuple(sorted(item["params"].items())), item["output"])
        if key not in seen:
            defs.append(item)
    return defs


def returns_df(kap_df):
    df = kap_df.reset_index().rename(columns={kap_df.reset_index().columns[0]: "Tarih"})
    df["Tarih"] = pd.to_datetime(df["Tarih"], errors="coerce")
    df = df.dropna(subset=["Tarih"]).sort_values("Tarih")
    today = df["Tarih"].max()
    tstr = today.strftime("%d.%m.%Y")
    div = lambda a, b: np.nan if (a is None or b is None or pd.isna(a) or pd.isna(b) or b == 0) else (a / b - 1) * 100
    cols = [
        "Tarih", "Hisse Kodu", "Fiyat", "Günlük%", "Haftalık%", "Aylık%",
        "6 Aylık%", "Yıllık%", "Yıl Düşük", "Yıl Yüksek", "Max Kar/Zarar",
    ]
    rows = []
    for col in [c for c in df.columns if c != "Tarih"]:
        s = clean_series(df.set_index("Tarih")[col].sort_index())
        s = s[~s.index.duplicated(keep="last")]
        if today not in s.index or pd.isna(s.loc[today]):
            rows.append([tstr, col] + [np.nan] * 9)
            continue
        ft = float(s.loc[today])
        pos = s.index.get_loc(today)
        pos = pos.stop - 1 if isinstance(pos, slice) else pos
        near = lambda off: (lambda v: div(ft, s.loc[v.max()]) if len(v) else np.nan)(s.index[s.index <= today - off])
        sub = s.loc[(s.index >= today - pd.DateOffset(years=1)) & (s.index <= today)].dropna()
        ylo, yhi = (float(sub.min()), float(sub.max())) if not sub.empty else (np.nan, np.nan)
        mm = (
            np.nan
            if sub.empty or ylo == 0 or yhi == 0
            else ((yhi / ylo - 1) * 100 if sub.idxmin() < sub.idxmax() else (ylo / yhi - 1) * 100)
        )
        rows.append([
            tstr, col, ft,
            div(ft, s.iloc[pos - 1]) if pos > 0 else np.nan,
            near(pd.DateOffset(weeks=1)),
            near(pd.DateOffset(months=1)),
            near(pd.DateOffset(months=6)),
            near(pd.DateOffset(years=1)),
            ylo, yhi, mm,
        ])
    out = pd.DataFrame(rows, columns=cols)
    for c in cols[2:]:
        out[c] = pd.to_numeric(out[c], errors="coerce").round(2)
    return out


def main():
    try:
        df_csv = pd.read_csv(DATES_CSV, encoding="utf-8")
        secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
        takip = [str(x).strip() for x in df_csv.iloc[:, 1].dropna().unique().tolist() if str(x).strip()]
        dates_sorted = sorted(set(pd.to_datetime(secili, dayfirst=True, errors="coerce").dropna().normalize()))
        if not dates_sorted or not takip:
            raise ValueError("dates.csv tarih veya hisse listesi boş.")

        tum = []
        for h in sorted(set(takip)):
            tum.extend(fetch_hist(h, dates_sorted[0] - pd.Timedelta(days=5), dates_sorted[-1] + pd.Timedelta(days=1)))
        df_raw = pd.DataFrame(tum)
        prices = {c: pivot_prices(df_raw, c, takip, dates_sorted) for c in PRICE_SHEETS}

        master = prices["Kapanış"].index.sort_values()
        defs = load_defs()
        ind_pages = {}
        for s in sorted(set(takip)):
            dfs = pd.DataFrame(
                {
                    k: clean_series(prices[sh].get(s))
                    for k, sh in [("close", "Kapanış"), ("high", "Yüksek"), ("low", "Düşük"), ("volume", "Hacim(Lot)")]
                },
                index=master,
            ).sort_index()
            for sa, ser in calc_ind(dfs, defs).items():
                al = ser.reindex(master)
                fv = al.first_valid_index()
                if fv is not None:
                    al.loc[al.index < fv] = pd.NA
                ind_pages.setdefault(sa, {})[s] = al

        ret = returns_df(prices["Kapanış"])
        used = set()
        with tempfile.NamedTemporaryFile(dir=".", prefix=".tmp_", suffix=".xlsx", delete=False) as tmp:
            tmp_path = tmp.name
        try:
            with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as w:
                for c, p in prices.items():
                    o = p.copy()
                    o.index = o.index.strftime("%d.%m.%Y")
                    o.to_excel(w, sheet_name=sheet_name(c, used))
                for k, sd in ind_pages.items():
                    o = pd.DataFrame(sd).sort_index(ascending=False)
                    o.index = o.index.strftime("%d.%m.%Y")
                    o.index.name = "Tarih"
                    o.to_excel(w, sheet_name=sheet_name(k, used))
                ret.to_excel(w, index=False, sheet_name=sheet_name("Getiri", used))
            os.replace(tmp_path, OUT_XLSX)
        except Exception:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            raise
        print(f"✅ {OUT_XLSX} oluşturuldu")
    except Exception as e:
        print(f"❌ {OUT_XLSX} oluşturulamadı: {e}\n{traceback.format_exc()}")
        raise


if __name__ == "__main__":
    main()
