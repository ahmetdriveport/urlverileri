import os
import tempfile
import traceback
import pandas as pd
import numpy as np
import yaml

IN_XLSX = os.environ.get("HISSE_XLSX", "hisse_fiyat.xlsx")
OUT_XLSX = os.environ.get("HISSE_INDIKATOR_XLSX", "hisse_indikator.xlsx")


def clean_numeric_series(s):
    if s is None:
        return pd.Series(dtype=float)
    s = (
        s.astype(str)
        .str.replace(r"[^\d,.-]", "", regex=True)
        .str.replace(",", ".", regex=False)
    )
    s = s.replace("", pd.NA).replace("nan", pd.NA).replace("<NA>", pd.NA)
    return pd.to_numeric(s, errors="coerce")


def align_to_master(df, master_dates, tarih_kolon="Tarih"):
    if tarih_kolon in df.columns:
        df[tarih_kolon] = pd.to_datetime(df[tarih_kolon], dayfirst=True, errors="coerce")
        df = df.dropna(subset=[tarih_kolon]).set_index(tarih_kolon)
    master_sorted = pd.to_datetime(
        master_dates, dayfirst=True, errors="coerce"
    ).sort_values(ascending=True)
    df.index = pd.to_datetime(df.index, dayfirst=True, errors="coerce")
    df = df.reindex(master_sorted)
    for col in df.columns:
        ser = df[col]
        first_valid = ser.first_valid_index()
        if first_valid is not None:
            ser.loc[ser.index < first_valid] = pd.NA
            df[col] = ser
    return df


def normalize(x):
    if pd.isna(x):
        return None
    try:
        return round(float(x), 2)
    except Exception:
        return None


def ema_with_sma_start(series, length):
    s = pd.to_numeric(series, errors="coerce")
    if s.notna().sum() < length:
        return pd.Series(index=s.index, dtype=float)
    ema = pd.Series(index=s.index, dtype=float)
    valid = s.dropna()
    sma_start = valid.iloc[:length].mean()
    ema.loc[valid.index[length - 1]] = sma_start
    alpha = 2 / (length + 1)
    prev = sma_start
    for idx in valid.index[length:]:
        prev = alpha * valid.loc[idx] + (1 - alpha) * prev
        ema.loc[idx] = prev
    return ema


def calculate_rsi(series, period=14):
    s = pd.to_numeric(series, errors="coerce")
    d = s.diff()
    g = d.clip(lower=0)
    l = -d.clip(upper=0)
    ag = g.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    al = l.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    rs = ag / al
    return 100 - (100 / (1 + rs))


def calculate_macd(series, fast=12, slow=26, signal=9):
    s = pd.to_numeric(series, errors="coerce")
    f = ema_with_sma_start(s, fast)
    sl = ema_with_sma_start(s, slow)
    m = f - sl
    sig = m.ewm(span=signal, adjust=False, min_periods=signal).mean()
    return pd.DataFrame({"MACD": m, "SIGNAL": sig, "HIST": m - sig})


def calculate_bb(series, length=20, mult=2):
    s = pd.to_numeric(series, errors="coerce")
    ma = s.rolling(window=length, min_periods=length).mean()
    std = s.rolling(window=length, min_periods=length).std(ddof=0)
    up = ma + mult * std
    lo = ma - mult * std
    return pd.DataFrame({"UPPER": up, "MIDDLE": ma, "LOWER": lo})


def rma(series, length):
    return series.ewm(alpha=1 / length, adjust=False, min_periods=length).mean()


def calculate_diosc(h, l, c, length=14):
    h = pd.to_numeric(h, errors="coerce")
    l = pd.to_numeric(l, errors="coerce")
    c = pd.to_numeric(c, errors="coerce")
    up = h.diff()
    down = -l.diff()
    plus = np.where((up > down) & (up > 0), up, 0.0)
    minus = np.where((down > up) & (down > 0), down, 0.0)
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    trr = rma(tr, length)
    p = 100 * rma(pd.Series(plus, index=h.index), length) / trr
    m = 100 * rma(pd.Series(minus, index=h.index), length) / trr
    return p - m


def calculate_sma(series, length):
    s = pd.to_numeric(series, errors="coerce")
    return s.rolling(window=length, min_periods=length).mean()


def hesapla_indikatorler(df, tanimlar):
    sonuc = {}
    for t in tanimlar:
        k = t["kind"]
        p = t.get("params", {}) or {}
        o = t["output"]
        try:
            if k == "ema":
                sonuc[o] = ema_with_sma_start(df["close"], p.get("length", 20)).apply(normalize)
            elif k == "rsi":
                sonuc[o] = calculate_rsi(df["close"], p.get("length", 14)).apply(normalize)
            elif k == "macd":
                c = calculate_macd(
                    df["close"],
                    fast=p.get("fast", 12),
                    slow=p.get("slow", 26),
                    signal=p.get("signal", 9),
                )
                if isinstance(o, dict):
                    for src, dst in o.items():
                        sonuc[dst] = c[src].apply(normalize)
            elif k == "bollinger":
                bb = calculate_bb(
                    df["close"],
                    length=p.get("length", 20),
                    mult=p.get("mult", 2),
                )
                if isinstance(o, dict):
                    for src, dst in o.items():
                        if src in bb.columns:
                            sonuc[dst] = bb[src].apply(normalize)
                elif isinstance(o, str) and o:
                    sonuc[o] = bb["MIDDLE"].apply(normalize)
            elif k == "diosc":
                sonuc[o] = calculate_diosc(
                    df["high"], df["low"], df["close"], p.get("length", 14)
                ).apply(normalize)
            elif k == "hacim_sma":
                sonuc[o] = calculate_sma(df["volume"], p.get("length", 20)).apply(normalize)
        except Exception:
            bos = pd.Series(index=df.index, dtype=float).apply(normalize)
            if isinstance(o, dict):
                for dst in o.values():
                    sonuc[dst] = bos
            else:
                sonuc[o] = bos
    return sonuc


def yukle_ayarlar(path="data/indicators.yaml"):
    with open(path, "r", encoding="utf-8") as f:
        tanimlar = yaml.safe_load(f)["indikatorler"]
    mevcut = {
        (t.get("kind"), tuple(sorted((t.get("params") or {}).items())), str(t.get("output")))
        for t in tanimlar
    }
    varsayilan_hacim = [
        {"kind": "hacim_sma", "params": {"length": 20}, "output": "Hacim20"},
        {"kind": "hacim_sma", "params": {"length": 50}, "output": "Hacim50"},
    ]
    for item in varsayilan_hacim:
        key = (
            item["kind"],
            tuple(sorted(item["params"].items())),
            item["output"],
        )
        if key not in mevcut:
            tanimlar.append(item)
    return tanimlar


def xlsx_atomik_kaydet(out_xlsx, sayfa_df):
    klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=klasor, prefix=".tmp_", suffix=".xlsx", delete=False
    ) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as w:
            for sa, sd in sayfa_df.items():
                df_out = pd.concat(sd.values(), axis=1)
                df_out.columns = list(sd.keys())
                df_out.index.name = "Tarih"
                df_out = df_out.sort_index(ascending=False)
                df_out.index = pd.to_datetime(
                    df_out.index, dayfirst=True, errors="coerce"
                ).strftime("%d.%m.%Y")
                df_out.to_excel(w, sheet_name=sa)
        os.replace(tmp_path, out_xlsx)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def main():
    try:
        if not os.path.exists(IN_XLSX):
            raise FileNotFoundError(f"Kaynak Excel bulunamadı: {IN_XLSX}")

        xls = pd.ExcelFile(IN_XLSX)
        dfc = pd.read_excel(xls, "Kapanış", index_col=0)
        dfh = pd.read_excel(xls, "Yüksek", index_col=0)
        dfl = pd.read_excel(xls, "Düşük", index_col=0)
        dfv = (
            pd.read_excel(xls, "Hacim(Lot)", index_col=0)
            if "Hacim(Lot)" in xls.sheet_names
            else pd.DataFrame(index=dfc.index)
        )
        dfc.index = pd.to_datetime(dfc.index, dayfirst=True, errors="raise")
        dfh.index = pd.to_datetime(dfh.index, dayfirst=True, errors="raise")
        dfl.index = pd.to_datetime(dfl.index, dayfirst=True, errors="raise")
        if not dfv.empty:
            dfv.index = pd.to_datetime(dfv.index, dayfirst=True, errors="raise")
        master = dfc.index.sort_values(ascending=True)

        semboller = (
            pd.read_csv("data/dates.csv", encoding="utf-8", dtype=str)
            .iloc[:, 1]
            .dropna()
            .astype(str)
            .str.strip()
            .str.upper()
        )
        semboller = [s for s in semboller.unique().tolist() if s]

        ayarlar = yukle_ayarlar()
        sayfa_df = {}
        for s in semboller:
            try:
                dfs = pd.DataFrame(
                    {
                        "close": clean_numeric_series(dfc.get(s)),
                        "high": clean_numeric_series(dfh.get(s)),
                        "low": clean_numeric_series(dfl.get(s)),
                        "volume": clean_numeric_series(dfv.get(s) if not dfv.empty else None),
                    },
                    index=master,
                ).sort_index(ascending=True)
                sonuc = hesapla_indikatorler(dfs, ayarlar)
                for sa, ser in sonuc.items():
                    al = align_to_master(ser.to_frame(s), master)
                    if sa not in sayfa_df:
                        sayfa_df[sa] = {}
                    sayfa_df[sa][s] = al[s]
            except Exception as e_item:
                print(f"⚠️ {s} atlandı: {e_item}")

        if not sayfa_df:
            raise ValueError("Hiçbir sembol için indikatör üretilemedi.")

        xlsx_atomik_kaydet(OUT_XLSX, sayfa_df)
        print(f"✅ {OUT_XLSX} oluşturuldu (kaynak: {IN_XLSX})")
    except Exception as e:
        print(f"❌ {OUT_XLSX} oluşturulamadı: {e}")
        print(traceback.format_exc())


if __name__ == "__main__":
    main()
