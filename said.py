import os
import time
import borsapy as bp
import pandas as pd
from tarih_ayar import secili_tarihleri_bul


def temizle_sayi(s):
    if s is None or pd.isna(s):
        return None
    if isinstance(s, (int, float)):
        return float(s)
    s = str(s).strip()
    if not s:
        return None
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".")
    elif "." in s and len(s.split(".")[-1]) > 2:
        s = s.replace(".", "")
    try:
        return float(s)
    except Exception:
        return None


def temizle_hacim(s):
    val = temizle_sayi(s)
    if val is None or pd.isna(val):
        return None
    try:
        return int(round(val))
    except Exception:
        return None


def hisse_gecmis_cek(hisse, start_dt, end_dt, retries=3, delay=1.5):
    for attempt in range(1, retries + 1):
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

            idx_norm = df_h.index.normalize()
            df_h = df_h[
                (idx_norm >= pd.Timestamp(start_dt).normalize())
                & (idx_norm <= pd.Timestamp(end_dt).normalize())
            ].copy()

            cols = {str(c).lower(): c for c in df_h.columns}
            c_close = cols.get("close")
            c_high = cols.get("high")
            c_low = cols.get("low")
            c_vol = cols.get("volume")
            if not c_close:
                return []

            rows = []
            for dt_idx, r in df_h.iterrows():
                kap = temizle_sayi(r[c_close])
                if kap is None:
                    continue
                rows.append({
                    "Tarih": dt_idx.strftime("%d.%m.%Y"),
                    "Hisse": hisse,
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


def pivotla(df, kolon, takip, tarih):
    tarih_dt = pd.to_datetime(tarih, dayfirst=True, errors="coerce").dropna()
    d = df.copy()
    d["Tarih"] = pd.to_datetime(d["Tarih"], dayfirst=True, errors="coerce")
    d = d[d["Tarih"].isin(tarih_dt)].dropna(subset=["Tarih", "Hisse", kolon])
    d[kolon] = d[kolon].apply(temizle_sayi)
    p = d.pivot_table(index="Tarih", columns="Hisse", values=kolon, aggfunc="first").ffill()
    p = p[[h for h in p.columns if h in takip]]
    return p.sort_index(ascending=False).sort_index(axis=1)


try:
    df_csv = pd.read_csv("data/dates.csv", encoding="utf-8")
    secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
    takip = df_csv.iloc[:, 1].dropna().unique().tolist()
    secili_dt = pd.to_datetime(secili, dayfirst=True, errors="coerce").dropna()

    tum = []
    for h in takip:
        tum.extend(
            hisse_gecmis_cek(
                h,
                secili_dt.min() - pd.Timedelta(days=3),
                secili_dt.max() + pd.Timedelta(days=1),
            )
        )

    df = pd.DataFrame(tum)
    tablolar = {
        c: pivotla(df, c, takip, secili)
        for c in ["Kapanış", "Yüksek", "Düşük", "Hacim(Lot)"]
    }

    with pd.ExcelWriter("fiyat_said.xlsx", engine="openpyxl") as w:
        for c, p in tablolar.items():
            p.index = p.index.strftime("%d.%m.%Y")
            p.to_excel(w, sheet_name=c)

    print("✅ fiyat_said.xlsx oluşturuldu")
except Exception as e:
    print(f"❌ fiyat_said.xlsx oluşturulamadı: {e}")

if os.environ.get("CI") != "true":
    input("\nTamamlandı. Kapatmak için Enter tuşuna bas...")
