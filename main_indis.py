import io
import os
import tempfile
import zipfile
import pandas as pd
import requests
from tarih_ayar import secili_tarihleri_bul

ZIP_URL = "https://www.borsaistanbul.com/datum/PayEndeksleri.zip"
DATES_CSV = "data/dates.csv"
CSV_MAP = {
    "Kapanış": "data/endeks_kapanış.csv",
    "Yüksek": "data/endeks_yüksek.csv",
    "Düşük": "data/endeks_düşük.csv",
}
OUT_XLSX = "main_indis_fiyat.xlsx"
MAX_SATIR = 500


def temizle_sayi(s):
    if s is None or pd.isna(s):
        return None
    if isinstance(s, (int, float)):
        return float(s)
    txt = str(s).strip()
    if not txt:
        return None
    if "," in txt and "." in txt:
        txt = txt.replace(".", "").replace(",", ".")
    elif "," in txt:
        txt = txt.replace(",", ".")
    elif "." in txt and len(txt.split(".")[-1]) > 2:
        txt = txt.replace(".", "")
    try:
        return float(txt)
    except Exception:
        return None


def takip_endekslerini_yukle(dates_csv: str = DATES_CSV) -> list[str]:
    df_csv = pd.read_csv(dates_csv, encoding="utf-8", dtype=str)
    if df_csv.shape[1] < 3:
        raise ValueError(f"{dates_csv} içinde 3. sütun bulunamadı.")
    kodlar = [
        str(x).strip().upper()
        for x in df_csv.iloc[:, 2].dropna().tolist()
        if str(x).strip()
    ]
    if not kodlar:
        raise ValueError(f"{dates_csv} 3. sütunundan endeks kodu alınamadı.")
    return sorted(set(kodlar))


def referans_tarihleri_yukle(dates_csv: str = DATES_CSV) -> list[str]:
    df_csv = pd.read_csv(dates_csv, encoding="utf-8", dtype=str)
    secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
    tarih_dt_sorted = sorted(
        set(pd.to_datetime(secili, dayfirst=True, errors="coerce").dropna().normalize())
    )
    if not tarih_dt_sorted:
        raise ValueError("dates.csv içinden geçerli referans tarih seçilemedi.")
    return [d.strftime("%d.%m.%Y") for d in reversed(tarih_dt_sorted)]


def csv_ham_oku(csv_path: str) -> pd.DataFrame:
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"CSV bulunamadı: {csv_path}")

    df = pd.read_csv(csv_path, encoding="utf-8", dtype=str)
    if df.empty:
        raise ValueError(f"CSV boş: {csv_path}")

    tarih_col = "Tarih" if "Tarih" in df.columns else df.columns[0]
    raw_dates = [str(x).strip() for x in df[tarih_col].fillna("").tolist()]
    parsed = pd.to_datetime(raw_dates, format="%d.%m.%Y", errors="coerce")
    if parsed.isna().any():
        bozuk = [d for d, p in zip(raw_dates, parsed) if pd.isna(p)]
        raise ValueError(f"{csv_path} içinde bozuk tarih var: {bozuk[:5]}")

    norm_dates = [p.strftime("%d.%m.%Y") for p in parsed]
    if len(set(norm_dates)) != len(norm_dates):
        raise ValueError(f"{csv_path} içinde mükerrer tarih var.")

    df = df.copy()
    df[tarih_col] = norm_dates
    df = df.set_index(tarih_col)
    df.index.name = "Tarih"
    df.columns = [str(c).strip().upper() for c in df.columns]
    return df


def sirala_ve_kirp_500_desc(df: pd.DataFrame) -> pd.DataFrame:
    dt = pd.to_datetime(df.index, format="%d.%m.%Y")
    sirali = df.assign(_dt=dt).sort_values("_dt", ascending=False).drop(columns=["_dt"])
    sirali = sirali.iloc[:MAX_SATIR].copy()
    sirali.index.name = "Tarih"
    return sirali


def pay_endeksleri_zip_oku(
    takip_kodlari: list[str],
    url: str = ZIP_URL,
) -> tuple[str, dict[str, dict[str, float]]]:
    resp = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=20)
    resp.raise_for_status()

    hedef_set = {k.strip().upper() for k in takip_kodlari}

    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        hedef_ad = next(
            (n for n in zf.namelist() if n.lower().endswith("fiyatendeksleri_priceindices.csv")),
            None,
        )
        if not hedef_ad:
            raise ValueError("ZIP içinde FiyatEndeksleri_PriceIndices.csv bulunamadı.")

        raw = zf.read(hedef_ad)
        for enc in ("utf-8-sig", "cp1254", "latin1"):
            try:
                metin = raw.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        else:
            raise ValueError("FiyatEndeksleri_PriceIndices.csv decode edilemedi.")

        sep = ";" if metin.count(";") > metin.count(",") else ","
        df = pd.read_csv(io.StringIO(metin), sep=sep, dtype=str)
        if df.empty:
            raise ValueError("FiyatEndeksleri_PriceIndices.csv boş.")

        ilk_kod = str(df.iloc[0, 1]).strip().upper() if df.shape[1] > 1 else ""
        if ilk_kod in {"INDEX CODE", "ENDEKS KODU"}:
            df = df.iloc[1:].copy()

        cols = {c.strip().upper(): c for c in df.columns}
        c_kod = next((v for k, v in cols.items() if "ENDEKS KODU" in k or "INDEX CODE" in k), df.columns[1])
        c_kur = next((v for k, v in cols.items() if "KUR TURU" in k or "CURRENCY" in k), None)
        c_tar = next((v for k, v in cols.items() if "TARIH" in k or "TARİH" in k or "DATE" in k), None)
        c_kap = next((v for k, v in cols.items() if "KAPANIS" in k or "KAPANIŞ" in k or "CLOSING" in k), None)
        c_dus = next((v for k, v in cols.items() if "EN DUSUK" in k or "EN DÜŞÜK" in k or "LOWEST" in k), None)
        c_yuk = next((v for k, v in cols.items() if "EN YUKSEK" in k or "EN YÜKSEK" in k or "HIGHEST" in k), None)

        if not c_tar or not c_kap or not c_kur:
            raise ValueError("ZIP CSV içinde TARIH, KAPANIS veya KUR TURU kolonu eksik.")

        df = df[df[c_kur].astype(str).str.strip().str.upper() == "TRY"].copy()

        tarih_dt = pd.to_datetime(df[c_tar].astype(str).str.strip(), dayfirst=True, errors="coerce")
        df = df[tarih_dt.notna()].copy()
        if df.empty:
            raise ValueError("ZIP içinde TRY satırlarında geçerli tarih bulunamadı.")

        tarih_dt = tarih_dt.loc[df.index]
        zip_tarih = tarih_dt.max().strftime("%d.%m.%Y")
        df["_dt_str"] = tarih_dt.dt.strftime("%d.%m.%Y")

        df_gun = df[df["_dt_str"] == zip_tarih]

        kayit: dict[str, dict[str, float]] = {}
        for _, row in df_gun.iterrows():
            kod = str(row.get(c_kod, "")).strip().upper()
            if kod not in hedef_set:
                continue
            kap = temizle_sayi(row.get(c_kap))
            dus = temizle_sayi(row.get(c_dus)) if c_dus else kap
            yuk = temizle_sayi(row.get(c_yuk)) if c_yuk else kap
            kayit[kod] = {
                "Kapanış": kap,
                "Düşük": dus,
                "Yüksek": yuk,
            }

        if not kayit:
            raise ValueError(f"ZIP ({zip_tarih}) TRY satırlarında takip endekslerinden eşleşme yok.")

        return zip_tarih, kayit


def aday_csv_hazirla_bellekte(
    sayfa: str,
    df_csv: pd.DataFrame,
    zip_tarih: str,
    zip_kayit: dict[str, dict[str, float]],
) -> tuple[pd.DataFrame, bool]:
    dt_zip = pd.to_datetime(zip_tarih, format="%d.%m.%Y")
    dt_csv_max = pd.to_datetime(df_csv.index, format="%d.%m.%Y").max()

    if dt_zip == dt_csv_max:
        print(f"[CSV/ZIP] {sayfa}: eşit ({zip_tarih}), ZIP eklenmedi.")
        return sirala_ve_kirp_500_desc(df_csv), False

    if dt_zip < dt_csv_max:
        print(
            f"[UYARI] {sayfa}: ZIP ({zip_tarih}) CSV'den eski "
            f"({dt_csv_max.strftime('%d.%m.%Y')}), eklenmedi."
        )
        return sirala_ve_kirp_500_desc(df_csv), False

    yeni_satir = {col: "" for col in df_csv.columns}
    for col in df_csv.columns:
        val = zip_kayit.get(col, {}).get(sayfa)
        if val is not None:
            yeni_satir[col] = repr(float(val))

    df_yeni = pd.DataFrame([yeni_satir], index=[zip_tarih])
    df_yeni.index.name = "Tarih"

    df_aday = sirala_ve_kirp_500_desc(pd.concat([df_yeni, df_csv], axis=0))
    print(f"[ADAY] {sayfa}: {zip_tarih} (TRY) bellekte eklendi.")
    return df_aday, True


def dogrula_ve_ffill_bellekte(
    sayfa: str,
    df_aday: pd.DataFrame,
    ref_tarihler_desc: list[str],
) -> pd.DataFrame:
    csv_set = set(df_aday.index)
    ref_set = set(ref_tarihler_desc)

    eksik = sorted(ref_set - csv_set, key=lambda x: pd.to_datetime(x, format="%d.%m.%Y"))
    fazla = sorted(csv_set - ref_set, key=lambda x: pd.to_datetime(x, format="%d.%m.%Y"))
    if eksik or fazla:
        raise ValueError(
            f"{sayfa} aday tarihleri referans ile birebir uyuşmuyor! "
            f"Eksik ({len(eksik)}): {eksik[:5]} | Fazla ({len(fazla)}): {fazla[:5]}"
        )

    if list(df_aday.index) != ref_tarihler_desc:
        raise ValueError(f"{sayfa} aday tarih sırası referans ile birebir aynı değil.")

    df_num = df_aday.reindex(index=ref_tarihler_desc).sort_index(axis=1)
    for col in df_num.columns:
        df_num[col] = df_num[col].map(temizle_sayi)

    df_ffill = df_num.iloc[::-1].ffill().iloc[::-1]
    if len(df_ffill) >= 2 and df_ffill.iloc[0].equals(df_ffill.iloc[1]):
        print(f"[UYARI] {sayfa}: son iki gün tüm endekslerde birebir aynı.")
    return df_ffill


def csv_atomik_kaydet(csv_path: str, df: pd.DataFrame):
    hedef_klasor = os.path.dirname(os.path.abspath(csv_path))
    os.makedirs(hedef_klasor, exist_ok=True)

    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        newline="",
        dir=hedef_klasor,
        prefix=".tmp_",
        suffix=".csv",
        delete=False,
    ) as tmp:
        tmp_path = tmp.name
        df.to_csv(tmp, index=True, lineterminator="\n")

    os.replace(tmp_path, csv_path)


def xlsx_atomik_kaydet(out_xlsx: str, tablolar: dict[str, pd.DataFrame]):
    hedef_klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(hedef_klasor, exist_ok=True)

    with tempfile.NamedTemporaryFile(
        mode="wb",
        dir=hedef_klasor,
        prefix=".tmp_",
        suffix=".xlsx",
        delete=False,
    ) as tmp:
        tmp_path = tmp.name

    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
            for sayfa, df in tablolar.items():
                df_out = df.copy()
                df_out.index.name = "Tarih"
                df_out.to_excel(writer, sheet_name=sayfa)
        os.replace(tmp_path, out_xlsx)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def main():
    try:
        takip_kodlari = takip_endekslerini_yukle(DATES_CSV)
        ref_tarihler_desc = referans_tarihleri_yukle(DATES_CSV)
        zip_tarih, zip_kayit = pay_endeksleri_zip_oku(takip_kodlari, ZIP_URL)
        print(f"[ZIP] TRY Tarih: {zip_tarih} | Referans son tarih: {ref_tarihler_desc[0]}")

        aday_csvler = {}
        degisen_sayfalar = {}
        tablolar = {}

        for sayfa, yol in CSV_MAP.items():
            df_ham = csv_ham_oku(yol)
            df_aday, degisti = aday_csv_hazirla_bellekte(sayfa, df_ham, zip_tarih, zip_kayit)
            tablolar[sayfa] = dogrula_ve_ffill_bellekte(sayfa, df_aday, ref_tarihler_desc)
            aday_csvler[sayfa] = (yol, df_aday)
            degisen_sayfalar[sayfa] = degisti

        ilk_sayfa = next(iter(tablolar))
        baz_idx = tablolar[ilk_sayfa].index
        for sayfa, df in tablolar.items():
            if not df.index.equals(baz_idx):
                raise ValueError(f"Sayfa tarihleri uyuşmuyor: {ilk_sayfa} != {sayfa}")

        for sayfa, (yol, df_aday) in aday_csvler.items():
            if degisen_sayfalar[sayfa]:
                csv_atomik_kaydet(yol, df_aday)
                print(f"[CSV] Güncellendi: {yol}")

        xlsx_atomik_kaydet(OUT_XLSX, tablolar)
        print(f"✅ {OUT_XLSX} güncellendi | Satır: {len(ref_tarihler_desc)}")
    except Exception as e:
        print(f"❌ İşlem iptal edildi (CSV ve {OUT_XLSX} korundu): {e}")


if __name__ == "__main__":
    main()
