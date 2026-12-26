import io, os, tempfile, zipfile, numpy as np, pandas as pd, requests, yaml
from openpyxl.utils import get_column_letter
from tarih_ayar import secili_tarihleri_bul

ZIP_URL = "https://www.borsaistanbul.com/datum/PayEndeksleri.zip"
DATES_CSV, YAML_PATH, OUT_XLSX, MAX_SATIR = "data/dates.csv", "data/indicators.yaml", "endeks.xlsx", 500
CSV_MAP = {"Kapanış": "data/endeks_kapanış.csv", "Yüksek": "data/endeks_yüksek.csv", "Düşük": "data/endeks_düşük.csv"}

def num(v):
    if v is None or pd.isna(v): return None
    if isinstance(v, (int, float, np.number)): return float(v)
    t = str(v).strip()
    if not t or t.lower() in {"nan", "none"}: return None
    if "," in t and "." in t: t = t.replace(".", "").replace(",", ".") if t.rfind(",") > t.rfind(".") else t.replace(",", "")
    elif "," in t: t = t.replace(",", ".")
    elif t.count(".") > 1 or ("." in t and len(t.split(".")[-1]) > 2): t = t.replace(".", "")
    try: return float(t)
    except Exception: return None

def atomic_write(path, fn):
    d = os.path.dirname(os.path.abspath(path)); os.makedirs(d, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=d, prefix=".tmp_", delete=False) as tmp: p = tmp.name
    try: fn(p); os.replace(p, path)
    except Exception: os.path.exists(p) and os.remove(p); raise

def read_csv_idx(path):
    df = pd.read_csv(path, encoding="utf-8", dtype=str)
    tc = "Tarih" if "Tarih" in df.columns else df.columns[0]
    dt = pd.to_datetime([str(x).strip() for x in df[tc].fillna("")], format="%d.%m.%Y", errors="coerce")
    if dt.isna().any(): raise ValueError(f"Bozuk tarih: {path}")
    df = df.copy(); df.index = pd.Index(dt.strftime("%d.%m.%Y"), name="Tarih"); df = df.drop(columns=[tc])
    if df.index.has_duplicates: raise ValueError(f"Mükerrer tarih: {path}")
    df.columns = [str(c).strip().upper() for c in df.columns]; return df

def clip_desc(df):
    return df.assign(_dt=pd.to_datetime(df.index, format="%d.%m.%Y")).sort_values("_dt", ascending=False).drop(columns=["_dt"]).iloc[:MAX_SATIR]

def zip_fetch(codes):
    r = requests.get(ZIP_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=20); r.raise_for_status()
    targets = {c.strip().upper() for c in codes}
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        name = next((n for n in zf.namelist() if n.lower().endswith("fiyatendeksleri_priceindices.csv")), None)
        if not name: raise ValueError("ZIP CSV yok.")
        raw = zf.read(name)
        for enc in ("utf-8-sig", "cp1254", "latin1"):
            try: txt = raw.decode(enc); break
            except UnicodeDecodeError: pass
        else: raise ValueError("Decode hatası.")
        df = pd.read_csv(io.StringIO(txt), sep=";" if txt.count(";") > txt.count(",") else ",", dtype=str)
        if str(df.iloc[0, 1]).strip().upper() in {"INDEX CODE", "ENDEKS KODU"}: df = df.iloc[1:].copy()
        cols = {c.strip().upper(): c for c in df.columns}
        ck = next((v for k, v in cols.items() if "ENDEKS KODU" in k or "INDEX CODE" in k), df.columns[1])
        cc = next((v for k, v in cols.items() if "KUR TURU" in k or "CURRENCY" in k), None)
        ct = next((v for k, v in cols.items() if any(x in k for x in ("TARIH", "TARİH", "DATE"))), None)
        cp = next((v for k, v in cols.items() if any(x in k for x in ("KAPANIS", "KAPANIŞ", "CLOSING"))), None)
        cl = next((v for k, v in cols.items() if any(x in k for x in ("EN DUSUK", "EN DÜŞÜK", "LOWEST"))), None)
        ch = next((v for k, v in cols.items() if any(x in k for x in ("EN YUKSEK", "EN YÜKSEK", "HIGHEST"))), None)
        df = df[df[cc].astype(str).str.strip().str.upper() == "TRY"].copy()
        tdt = pd.to_datetime(df[ct].astype(str).str.strip(), dayfirst=True, errors="coerce")
        df = df[tdt.notna()].copy(); tdt = tdt.loc[df.index]; zdate = tdt.max().strftime("%d.%m.%Y")
        out = {}
        for _, row in df[tdt.dt.strftime("%d.%m.%Y") == zdate].iterrows():
            k = str(row.get(ck, "")).strip().upper()
            if k in targets:
                kap = num(row.get(cp))
                out[k] = {"Kapanış": kap, "Düşük": num(row.get(cl)) if cl else kap, "Yüksek": num(row.get(ch)) if ch else kap}
        if not out: raise ValueError(f"ZIP ({zdate}) eşleşme yok.")
        return zdate, out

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
                f, sl = ema_sma(df["close"], p.get("fast", 12)), ema_sma(df["close"], p.get("slow", 26))
                m = f - sl; sig = m.ewm(span=p.get("signal", 9), adjust=False, min_periods=p.get("signal", 9)).mean()
                for s, d in (o or {}).items(): res[d] = {"MACD": m, "SIGNAL": sig, "HIST": m - sig}[s].map(rnd)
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
                mk = 100 * pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=h.index).ewm(alpha=1/n, adjust=False, min_periods=n).mean() / tr
                res[o] = (pk - mk).map(rnd)
        except Exception:
            for d in (o.values() if isinstance(o, dict) else [o]): res[d] = pd.Series(index=df.index, dtype=float)
    return res

def returns_df(kap_df):
    df = kap_df.reset_index().rename(columns={kap_df.reset_index().columns[0]: "Tarih"})
    df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
    df = df.dropna(subset=["Tarih"]).sort_values("Tarih")
    today = df["Tarih"].max(); tstr = today.strftime("%d.%m.%Y")
    div = lambda a, b: np.nan if (a is None or b is None or pd.isna(a) or pd.isna(b) or b == 0) else (a / b - 1) * 100
    cols = ["Tarih", "Hisse Kodu", "Fiyat", "Günlük%", "Haftalık%", "Aylık%", "6 Aylık%", "Yıllık%", "Yıl Düşük", "Yıl Yüksek", "Max Kar/Zarar"]
    rows = []
    for col in [c for c in df.columns if c != "Tarih"]:
        s = pd.to_numeric(df.set_index("Tarih")[col].sort_index().map(num), errors="coerce")
        s = s[~s.index.duplicated(keep="last")]
        if today not in s.index or pd.isna(s.loc[today]): rows.append([tstr, col] + [np.nan] * 9); continue
        ft = float(s.loc[today]); pos = s.index.get_loc(today); pos = pos.stop - 1 if isinstance(pos, slice) else pos
        near = lambda off: (lambda v: div(ft, s.loc[v.max()]) if len(v) else np.nan)(s.index[s.index <= today - off])
        sub = s.loc[(s.index >= today - pd.DateOffset(years=1)) & (s.index <= today)].dropna()
        ylo, yhi = (float(sub.min()), float(sub.max())) if not sub.empty else (np.nan, np.nan)
        mm = np.nan if sub.empty or ylo == 0 or yhi == 0 else ((yhi / ylo - 1) * 100 if sub.idxmin() < sub.idxmax() else (ylo / yhi - 1) * 100)
        rows.append([tstr, col, ft, div(ft, s.iloc[pos - 1]) if pos > 0 else np.nan, near(pd.DateOffset(weeks=1)), near(pd.DateOffset(months=1)), near(pd.DateOffset(months=6)), near(pd.DateOffset(years=1)), ylo, yhi, mm])
    out = pd.DataFrame(rows, columns=cols)
    for c in cols[2:]: out[c] = pd.to_numeric(out[c], errors="coerce").round(2)
    return out

def main():
    df_dates = pd.read_csv(DATES_CSV, encoding="utf-8", dtype=str)
    codes = sorted({str(x).strip().upper() for x in df_dates.iloc[:, 2].dropna() if str(x).strip()})
    ref = [d.strftime("%d.%m.%Y") for d in reversed(sorted({pd.to_datetime(x, dayfirst=True, errors="coerce").normalize() for x in secili_tarihleri_bul(df_dates["Tarih"].dropna().tolist()) if pd.notna(pd.to_datetime(x, dayfirst=True, errors="coerce"))}))]
    zdate, zmap = zip_fetch(codes)
    tables = {}
    for sheet, path in CSV_MAP.items():
        ham = read_csv_idx(path); zdt = pd.to_datetime(zdate, format="%d.%m.%Y"); cmax = pd.to_datetime(ham.index, format="%d.%m.%Y").max()
        if zdt > cmax:
            row = {c: (repr(float(zmap[c][sheet])) if zmap.get(c, {}).get(sheet) is not None else "") for c in ham.columns}
            cand = clip_desc(pd.concat([pd.DataFrame([row], index=pd.Index([zdate], name="Tarih")), ham]))
            atomic_write(path, lambda p, d=cand: d.to_csv(p, mode="w", encoding="utf-8", lineterminator="\n"))
        else: cand = clip_desc(ham)
        if set(cand.index) != set(ref) or list(cand.index) != ref: raise ValueError(f"Tarih uyuşmazlığı: {sheet}")
        num_df = cand.reindex(index=ref).sort_index(axis=1).apply(lambda s: s.map(num))
        tables[sheet] = num_df.iloc[::-1].ffill().iloc[::-1]
    master = pd.to_datetime(tables["Kapanış"].index, dayfirst=True).sort_values()
    defs = yaml.safe_load(open(YAML_PATH, encoding="utf-8"))["indikatorler"]
    ind_pages = {}
    for h in codes:
        dfs = pd.DataFrame({k: pd.to_numeric(tables[s].get(h).map(num) if h in tables[s] else pd.Series(index=tables[s].index), errors="coerce").set_axis(pd.to_datetime(tables[s].index, dayfirst=True)) for k, s in [("close", "Kapanış"), ("high", "Yüksek"), ("low", "Düşük")]}, index=master)
        for sa, ser in calc_ind(dfs, defs).items():
            al = ser.reindex(master); fv = al.first_valid_index()
            if fv is not None: al.loc[al.index < fv] = pd.NA
            ind_pages.setdefault(f"IND_{sa}", {})[h] = al
    ret = returns_df(tables["Kapanış"])
    used = set()
    sname = lambda n: (lambda base: (used.add(base) or base) if base not in used else next(cand for i in range(2, 99) if (cand := f"{base[:31-len(f'_{i}')]}_{i}") not in used))( "".join(c for c in n if c not in r'[]:*?/\\')[:31] or "Sheet")
    def write_xlsx(p):
        with pd.ExcelWriter(p, engine="openpyxl", mode="w") as w:
            for k, df in tables.items():
                o = df.copy(); o.index.name = "Tarih"; o.to_excel(w, sheet_name=sname(k))
            for k, sd in ind_pages.items():
                o = pd.DataFrame(sd).sort_index(ascending=False); o.index = o.index.strftime("%d.%m.%Y"); o.index.name = "Tarih"; o.to_excel(w, sheet_name=sname(k))
            gs = sname("Getiri"); ret.to_excel(w, index=False, sheet_name=gs); ws = w.sheets[gs]
            for i, col in enumerate(ret.columns, 1):
                ws.column_dimensions[get_column_letter(i)].width = max(len(col) + 4, 14)
                fmt = "#,##0.00" if col in {"Fiyat", "Yıl Düşük", "Yıl Yüksek"} else ("0.00" if i > 3 else None)
                if fmt:
                    for r in range(2, len(ret) + 2):
                        if ws.cell(r, i).value is not None: ws.cell(r, i).number_format = fmt
    atomic_write(OUT_XLSX, write_xlsx)
    print(f"✅ {OUT_XLSX} hazır")

if __name__ == "__main__": main()
