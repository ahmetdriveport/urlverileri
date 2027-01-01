import os
import tempfile
import time
import borsapy as bp
import pandas as pd
from tarih_ayar import DEFAULT_GUN_SAYISI, secili_tarihleri_bul

DATES_CSV = "data/dates.csv"
OUT_XLSX = "hisse_fiyat.xlsx"
SHEETS = ["Kapanış", "Yüksek", "Düşük", "Hacim(Lot)"]


def temizle_sayi(s):
    if s is None or pd.isna(s):
        return None
    if isinstance(s, (int, float)):
        return float(s)
    t = str(s).strip()
    if not t:
        return None
    if "," in t and "." in t:
        t = t.replace(".", "").replace(",", ".")
    elif "," in t:
        t = t.replace(",", ".")
    elif "." in t and len(t.split(".")[-1]) > 2:
        t = t.replace(".", "")
    try:
        return float(t)
    except Exception:
        return None


def temizle_hacim(s):
    v = temizle_sayi(s)
    if v is None or pd.isna(v):
        return None
    try:
        return int(round(v))
    except Exception:
        return None


def hisse_gecmis_cek(hisse, start_dt, end_dt, retries=3, delay=1.5):
    h_norm = str(hisse).strip().upper()
    for attempt in range(1, retries + 1):
        try:
            hist = bp.Ticker(h_norm).history(start=start_dt, end=end_dt, interval="1d")
            if hist is None or hist.empty:
                hist = bp.Ticker(h_norm).history(period="max", interval="1d")
            if hist is None or hist.empty:
                return []

            df_h = hist.copy()
            df_h.index = pd.to_datetime(df_h.index, errors="coerce")
            df_h = df_h[df_h.index.notna()].copy()
            if getattr(df_h.index, "tz", None) is not None:
                df_h.index = df_h.index.tz_localize(None)

            idx_norm = df_h.index.normalize()
            df_h = df_h[(idx_norm >= start_dt) & (idx_norm <= end_dt)].copy()

            cols = {str(c).lower(): c for c in df_h.columns}
            c_close, c_high, c_low, c_vol = (
                cols.get("close"),
                cols.get("high"),
                cols.get("low"),
                cols.get("volume"),
            )
            if not c_close:
                return []

            rows = []
            for dt_idx, r in df_h.iterrows():
                kap = temizle_sayi(r[c_close])
                if kap is None:
                    continue
                rows.append({
                    "Tarih": dt_idx.normalize(),
                    "Hisse": h_norm,
                    "Kapanış": kap,
                    "Yüksek": temizle_sayi(r[c_high]) if c_high else kap,
                    "Düşük": temizle_sayi(r[c_low]) if c_low else kap,
                    "Hacim(Lot)": temizle_hacim(r[c_vol]) if c_vol else 0,
                })
            return rows
        except Exception:
            if attempt < retries:
                time.sleep(delay * attempt)
    return []


def pivotla(df, kolon, takip, ref_dt_desc):
    hisseler = sorted({str(h).strip().upper() for h in takip if str(h).strip()})
    ref_asc = pd.DatetimeIndex(ref_dt_desc).sort_values(ascending=True)
    if df.empty:
        return pd.DataFrame(index=ref_dt_desc, columns=hisseler)

    d = df.copy()
    d["Tarih"] = pd.to_datetime(d["Tarih"], errors="coerce").dt.normalize()
    d["Hisse"] = d["Hisse"].astype(str).str.strip().str.upper()
    d = d[d["Tarih"].isin(ref_asc) & d["Hisse"].isin(hisseler)].dropna(
        subset=["Tarih", "Hisse", kolon]
    )
    d[kolon] = d[kolon].apply(temizle_hacim if kolon == "Hacim(Lot)" else temizle_sayi)

    p = d.pivot_table(index="Tarih", columns="Hisse", values=kolon, aggfunc="first")
    p = p.reindex(index=ref_asc, columns=hisseler).ffill()
    return p.reindex(ref_dt_desc).sort_index(axis=1)


def xlsx_atomik_kaydet(out_xlsx, tablolar):
    klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=klasor, prefix=".tmp_", suffix=".xlsx", delete=False
    ) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as w:
            for c, p in tablolar.items():
                p_out = p.copy()
                p_out.index = pd.DatetimeIndex(p_out.index).strftime("%d.%m.%Y")
                p_out.index.name = "Tarih"
                p_out.to_excel(w, sheet_name=c)
        os.replace(tmp_path, out_xlsx)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def main():
    try:
        df_csv = pd.read_csv(DATES_CSV, encoding="utf-8", dtype=str)
        col0 = df_csv.columns[0]
        secili = secili_tarihleri_bul(df_csv[col0].dropna().tolist(), hedef=DEFAULT_GUN_SAYISI)
        takip = sorted({str(x).strip().upper() for x in df_csv.iloc[:, 1].dropna() if str(x).strip()})

        ref_dt_asc = sorted({
            pd.to_datetime(x, format="%d.%m.%Y", errors="coerce").normalize()
            for x in secili
            if str(x).strip()
        })
        ref_dt_asc = [d for d in ref_dt_asc if pd.notna(d)]
        if not ref_dt_asc or not takip:
            raise ValueError("dates.csv içinden geçerli tarih veya hisse listesi alınamadı.")

        ref_dt_desc = list(reversed(ref_dt_asc))
        start_dt = ref_dt_asc[0] - pd.Timedelta(days=10)
        end_dt = ref_dt_asc[-1] + pd.Timedelta(days=1)

        tum = []
        for h in takip:
            tum.extend(hisse_gecmis_cek(h, start_dt, end_dt))

        df = pd.DataFrame(tum)
        tablolar = {c: pivotla(df, c, takip, ref_dt_desc) for c in SHEETS}
        xlsx_atomik_kaydet(OUT_XLSX, tablolar)
        print(f"✅ {OUT_XLSX} oluşturuldu ({len(ref_dt_desc)} satır)")
    except Exception as e:
        print(f"❌ {OUT_XLSX} oluşturulamadı: {e}")


if __name__ == "__main__":
    main()
