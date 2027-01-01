import os
import tempfile
import time
import pandas as pd
from tarih_ayar import secili_tarihleri_bul

DATES_CSV = "data/dates.csv"
CSV_MAP = {
    "Kapanış": "data/endeks_kapanış.csv",
    "Yüksek": "data/endeks_yüksek.csv",
    "Düşük": "data/endeks_düşük.csv",
}
OUT_XLSX = "endeks_fiyat.xlsx"
MAX_SATIR = 500


def tekrar_dene(
    fn,
    retries: int = 3,
    delay: float = 1.0,
    retry_exceptions=(OSError, PermissionError, pd.errors.EmptyDataError),
):
    for attempt in range(1, retries + 1):
        try:
            return fn()
        except retry_exceptions:
            if attempt == retries:
                raise
            time.sleep(delay * attempt)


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


def takip_endekslerini_yukle(dates_csv: str = DATES_CSV) -> list[str]:
    df = tekrar_dene(lambda: pd.read_csv(dates_csv, encoding="utf-8", dtype=str))
    if df.shape[1] < 3:
        raise ValueError(f"{dates_csv} içinde 3. sütun bulunamadı.")
    kodlar = sorted({str(x).strip().upper() for x in df.iloc[:, 2].dropna() if str(x).strip()})
    if not kodlar:
        raise ValueError(f"{dates_csv} 3. sütunundan endeks kodu alınamadı.")
    return kodlar


def referans_tarihleri_yukle(dates_csv: str = DATES_CSV, hedef: int = MAX_SATIR) -> list[str]:
    df = tekrar_dene(lambda: pd.read_csv(dates_csv, encoding="utf-8", dtype=str))
    if df.empty:
        raise ValueError(f"{dates_csv} boş.")
    raw = [str(x).strip() for x in df.iloc[:, 0].dropna() if str(x).strip()]
    secili = secili_tarihleri_bul(raw, hedef=hedef)
    dt = sorted({
        pd.to_datetime(x, format="%d.%m.%Y", errors="coerce").normalize()
        for x in secili
        if str(x).strip()
    })
    dt = [d for d in dt if pd.notna(d)][-hedef:]
    if not dt:
        raise ValueError("dates.csv içinden geçerli referans tarih seçilemedi.")
    return [d.strftime("%d.%m.%Y") for d in reversed(dt)]


def csv_oku(csv_path: str) -> pd.DataFrame:
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"CSV bulunamadı: {csv_path}")
    df = tekrar_dene(lambda: pd.read_csv(csv_path, encoding="utf-8", dtype=str))
    if df.empty:
        raise ValueError(f"CSV boş: {csv_path}")
    col0 = "Tarih" if "Tarih" in df.columns else df.columns[0]
    parsed = pd.to_datetime(df[col0].astype(str).str.strip(), format="%d.%m.%Y", errors="coerce")
    if parsed.isna().any():
        raise ValueError(f"{csv_path} içinde bozuk tarih var.")
    df = (
        df.assign(_dt=parsed.dt.normalize())
        .drop_duplicates("_dt", keep="last")
        .set_index("_dt")
        .drop(columns=[col0], errors="ignore")
    )
    df.columns = [str(c).strip().upper() for c in df.columns]
    return df


def hizala_ve_doldur(
    sayfa: str,
    csv_path: str,
    ref_desc: list[str],
    kodlar: list[str],
) -> pd.DataFrame:
    df = csv_oku(csv_path)
    ref_dt = pd.to_datetime(ref_desc, format="%d.%m.%Y")
    ref_asc = ref_dt.sort_values(ascending=True)

    eksik_cnt = len(set(ref_asc) - set(df.index))
    fazla_cnt = len(set(df.index) - set(ref_asc))
    if eksik_cnt or fazla_cnt:
        print(f"[KIYAS] {sayfa}: eksik={eksik_cnt}, fazla={fazla_cnt}")

    hedef_kodlar = sorted({str(c).strip().upper() for c in kodlar if str(c).strip()})
    eksik_kodlar = sorted(set(hedef_kodlar) - set(df.columns))
    if eksik_kodlar:
        print(f"[UYARI] {sayfa}: CSV'de olmayan takip endeksleri -> {', '.join(eksik_kodlar)}")

    out = df.reindex(index=ref_asc, columns=hedef_kodlar).ffill().reindex(ref_dt)
    for c in out.columns:
        out[c] = out[c].map(temizle_sayi)
    out.index = out.index.strftime("%d.%m.%Y")
    out.index.name = "Tarih"

    if len(out) >= 2 and out.iloc[0].equals(out.iloc[1]):
        print(f"[UYARI] {sayfa}: son iki gün tüm endekslerde birebir aynı.")
    return out


def xlsx_atomik_kaydet(out_xlsx: str, tablolar: dict[str, pd.DataFrame]):
    klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(klasor, exist_ok=True)

    def _yaz():
        with tempfile.NamedTemporaryFile(
            mode="wb", dir=klasor, prefix=".tmp_", suffix=".xlsx", delete=False
        ) as tmp:
            tmp_path = tmp.name
        try:
            with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
                for sayfa, df in tablolar.items():
                    df.to_excel(writer, sheet_name=sayfa)
            os.replace(tmp_path, out_xlsx)
        except Exception:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            raise

    tekrar_dene(_yaz, retries=3, delay=1.0, retry_exceptions=(OSError, PermissionError))


def main():
    try:
        kodlar = takip_endekslerini_yukle(DATES_CSV)
        ref_desc = referans_tarihleri_yukle(DATES_CSV, hedef=MAX_SATIR)
        tablolar = {
            sayfa: hizala_ve_doldur(sayfa, yol, ref_desc, kodlar)
            for sayfa, yol in CSV_MAP.items()
        }

        baz_idx = next(iter(tablolar.values())).index
        for sayfa, df in tablolar.items():
            if not df.index.equals(baz_idx):
                raise ValueError(f"Sayfa tarihleri uyuşmuyor: {sayfa}")

        xlsx_atomik_kaydet(OUT_XLSX, tablolar)
        print(f"✅ {OUT_XLSX} güncellendi | Satır: {len(ref_desc)}")
    except Exception as e:
        print(f"❌ İşlem iptal edildi ({OUT_XLSX} korundu): {e}")


if __name__ == "__main__":
    main()
