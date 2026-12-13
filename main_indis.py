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


def endeks_gecmis_cek(endeks, start_dt, end_dt, retries=3, delay=1.5):
    for attempt in range(1, retries + 1):
        try:
            idx = bp.Index(endeks)
            hist = idx.history(start=start_dt, end=end_dt, interval="1d")
            if hist is None or hist.empty:
                print(f"⚠️ {endeks} (deneme {attempt}): boş veri")
                if attempt < retries:
                    time.sleep(delay * attempt)
                continue

            df_h = hist.copy()
            df_h.index = pd.to_datetime(df_h.index, errors="coerce")
            df_h = df_h[df_h.index.notna()].copy()
            if getattr(df_h.index, "tz", None) is not None:
                df_h.index = df_h.index.tz_convert("Europe/Istanbul").tz_localize(None)

            idx_norm = df_h.index.normalize()
            df_h = df_h[
                (idx_norm >= pd.Timestamp(start_dt).normalize())
                & (idx_norm <= pd.Timestamp(end_dt).normalize())
            ].copy()

            if df_h.empty:
                print(f"⚠️ {endeks}: tarih aralığında satır yok")
                return []

            cols = {str(c).lower(): c for c in df_h.columns}
            c_close = cols.get("close")
            c_high = cols.get("high")
            c_low = cols.get("low")
            c_vol = cols.get("volume")
            if not c_close:
                print(f"⚠️ {endeks}: Close sütunu yok")
                return []

            rows = []
            for dt_idx, r in df_h.iterrows():
                kap = temizle_sayi(r[c_close])
                if kap is None:
                    continue
                rows.append({
                    "Tarih": dt_idx.normalize(),
                    "Hisse": endeks,
                    "Kapanış": kap,
                    "Yüksek": temizle_sayi(r[c_high]) if c_high else kap,
                    "Düşük": temizle_sayi(r[c_low]) if c_low else kap,
                    "Hacim(Lot)": temizle_hacim(r[c_vol]) if c_vol else 0,
                })
            print(f"✅ {endeks}: {len(rows)} satır")
            return rows
        except Exception as e:
            print(f"⚠️ {endeks} (deneme {attempt}) hata: {e}")
            if attempt < retries:
                time.sleep(delay * attempt)
    print(f"⚠️ {endeks}: veri alınamadı")
    return []


def pivotla(df, kolon, takip, tarih_dt_sorted):
    hisseler_sorted = sorted(set(takip))
    tarih_asc = sorted(tarih_dt_sorted)
    if df.empty:
        return pd.DataFrame(index=tarih_asc, columns=hisseler_sorted).sort_index(ascending=False)

    d = df.copy()
    d["Tarih"] = pd.to_datetime(d["Tarih"], errors="coerce").dt.normalize()
    d = d[d["Tarih"].isin(tarih_asc) & d["Hisse"].isin(hisseler_sorted)].dropna(
        subset=["Tarih", "Hisse", kolon]
    )
    d[kolon] = d[kolon].apply(temizle_sayi)

    p = d.pivot_table(index="Tarih", columns="Hisse", values=kolon, aggfunc="first")
    p = p.reindex(index=tarih_asc, columns=hisseler_sorted).ffill()
    return p.sort_index(ascending=False).sort_index(axis=1)


try:
    df_csv = pd.read_csv("data/dates.csv", encoding="utf-8")
    secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
    takip = [str(x).strip() for x in df_csv.iloc[:, 2].dropna().unique().tolist() if str(x).strip()]

    tarih_dt_sorted = sorted(
        set(pd.to_datetime(secili, dayfirst=True, errors="coerce").dropna().normalize())
    )
    if not tarih_dt_sorted or not takip:
        raise ValueError("dates.csv içinden geçerli tarih veya endeks listesi alınamadı.")

    print(f"Endeks sayısı: {len(set(takip))} | Tarih aralığı: {tarih_dt_sorted[0].date()} -> {tarih_dt_sorted[-1].date()}")
    start_dt = tarih_dt_sorted[0] - pd.Timedelta(days=5)
    end_dt = tarih_dt_sorted[-1] + pd.Timedelta(days=1)

    tum = []
    for h in sorted(set(takip)):
        tum.extend(endeks_gecmis_cek(h, start_dt, end_dt))

    df = pd.DataFrame(tum)
    tablolar = {
        c: pivotla(df, c, takip, tarih_dt_sorted)
        for c in ["Kapanış", "Yüksek", "Düşük", "Hacim(Lot)"]
    }

    with pd.ExcelWriter("main_indis_fiyat.xlsx", engine="openpyxl") as w:
        for c, p in tablolar.items():
            p_out = p.copy()
            p_out.index = p_out.index.strftime("%d.%m.%Y")
            p_out.to_excel(w, sheet_name=c)

    print("✅ main_indis_fiyat.xlsx oluşturuldu")
except Exception as e:
    print(f"❌ main_indis_fiyat.xlsx oluşturulamadı: {e}")
