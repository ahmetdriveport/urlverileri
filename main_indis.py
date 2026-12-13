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


def ham_endeks_verisi_cek(endeksler, period="2y", retries=3, delay=1.5, sleep_sec=0.2):
    """1. Adım: Masaüstündeki 2y yapısıyla tüm endekslerin ham verisini toplar."""
    tum_satirlar = []
    toplam = len(endeksler)

    for i, sym in enumerate(endeksler, start=1):
        alindi = False
        for attempt in range(1, retries + 1):
            try:
                hist = bp.Index(sym).history(period=period, interval="1d")
                if hist is None or hist.empty:
                    if attempt < retries:
                        time.sleep(delay * attempt)
                    continue

                df_h = hist.copy()
                df_h.index = pd.to_datetime(df_h.index, errors="coerce")
                df_h = df_h[df_h.index.notna()].copy()
                if getattr(df_h.index, "tz", None) is not None:
                    df_h.index = df_h.index.tz_convert("Europe/Istanbul").tz_localize(None)

                cols = {str(c).lower(): c for c in df_h.columns}
                c_close = cols.get("close")
                c_high = cols.get("high")
                c_low = cols.get("low")
                c_vol = cols.get("volume")
                if not c_close:
                    break

                satir_sayisi = 0
                for dt_idx, r in df_h.iterrows():
                    kap = temizle_sayi(r[c_close])
                    if kap is None:
                        continue
                    tum_satirlar.append({
                        "Tarih": dt_idx.normalize(),
                        "Hisse": sym,
                        "Kapanış": kap,
                        "Yüksek": temizle_sayi(r[c_high]) if c_high else kap,
                        "Düşük": temizle_sayi(r[c_low]) if c_low else kap,
                        "Hacim(Lot)": temizle_hacim(r[c_vol]) if c_vol else 0,
                    })
                    satir_sayisi += 1

                print(f"[{i:2d}/{toplam}] [OK]   {sym:6s} -> {satir_sayisi:4d} ham satır")
                alindi = True
                break
            except Exception as e:
                if attempt < retries:
                    time.sleep(delay * attempt)
                else:
                    print(f"[{i:2d}/{toplam}] [HATA] {sym:6s} -> {type(e).__name__}: {e}")

        if not alindi:
            print(f"[{i:2d}/{toplam}] [BOS]  {sym:6s} -> veri alınamadı")

        if sleep_sec > 0:
            time.sleep(sleep_sec)

    return pd.DataFrame(tum_satirlar)


def veriyi_temizle_ve_hizala(df_ham, kolon, takip, tarih_dt_sorted):
    """2. Adım: Ham veriyi temizler ve dates.csv 1. sütun tarihlerine hizalar."""
    hisseler_sorted = sorted(set(takip))
    tarih_asc = sorted(tarih_dt_sorted)

    if df_ham is None or df_ham.empty:
        return pd.DataFrame(index=tarih_asc, columns=hisseler_sorted).sort_index(ascending=False)

    d = df_ham.copy()
    d["Tarih"] = pd.to_datetime(d["Tarih"], errors="coerce").dt.normalize()
    d["Hisse"] = d["Hisse"].astype(str).str.strip().str.upper()
    d[kolon] = d[kolon].apply(temizle_sayi)

    d = d[d["Hisse"].isin(hisseler_sorted)].dropna(subset=["Tarih", "Hisse", kolon])
    d = d.sort_values("Tarih").drop_duplicates(subset=["Tarih", "Hisse"], keep="last")

    # dates.csv tarih omurgasına oturtmak için çekilen serinin son gününe kadar kapsayıcı aralık
    min_tarih = min(tarih_asc[0], d["Tarih"].min()) if not d.empty else tarih_asc[0]
    max_tarih = max(tarih_asc[-1], d["Tarih"].max()) if not d.empty else tarih_asc[-1]
    tam_gunler = pd.date_range(start=min_tarih, end=max_tarih, freq="D")

    p = d.pivot_table(index="Tarih", columns="Hisse", values=kolon, aggfunc="first")
    p = p.reindex(index=tam_gunler, columns=hisseler_sorted).ffill()
    p = p.reindex(index=tarih_asc)

    return p.sort_index(ascending=False).sort_index(axis=1)


def excele_yaz(tablolar, dosya_adi="main_indis_fiyat.xlsx"):
    """3. Adım: Hizalanmış tabloları Excel dosyasına yazar."""
    with pd.ExcelWriter(dosya_adi, engine="openpyxl") as w:
        for sayfa_adi, tablo in tablolar.items():
            p_out = tablo.copy()
            p_out.index = pd.to_datetime(p_out.index).strftime("%d.%m.%Y")
            p_out.to_excel(w, sheet_name=sayfa_adi)


try:
    df_csv = pd.read_csv("data/dates.csv", encoding="utf-8")

    # 1. sütundaki tarih omurgası ve 3. sütundaki endeks listesi
    ilk_sutun_tarihleri = df_csv.iloc[:, 0].dropna().tolist()
    secili = secili_tarihleri_bul(ilk_sutun_tarihleri)
    takip = sorted({
        str(x).strip().upper()
        for x in df_csv.iloc[:, 2].dropna().tolist()
        if str(x).strip()
    })

    tarih_dt_sorted = sorted(
        set(pd.to_datetime(secili, dayfirst=True, errors="coerce").dropna().normalize())
    )
    if not tarih_dt_sorted or not takip:
        raise ValueError("dates.csv içinden geçerli tarih veya endeks listesi alınamadı.")

    # 1) Tüm ham veriyi 2y yapısıyla çek
    df_ham = ham_endeks_verisi_cek(takip, period="2y")

    # 2) Veriyi temizle ve dates.csv 1. sütun tarihlerine hizala
    tablolar = {
        kolon: veriyi_temizle_ve_hizala(df_ham, kolon, takip, tarih_dt_sorted)
        for kolon in ["Kapanış", "Yüksek", "Düşük", "Hacim(Lot)"]
    }

    # 3) Excel'e yaz
    excele_yaz(tablolar, "main_indis_fiyat.xlsx")
    print("✅ main_indis_fiyat.xlsx oluşturuldu")
except Exception as e:
    print(f"❌ main_indis_fiyat.xlsx oluşturulamadı: {e}")
