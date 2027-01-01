import io
import os
import tempfile
import time
import zipfile
import pandas as pd
import requests

ZIP_URL = "https://www.borsaistanbul.com/datum/PayEndeksleri.zip"
CSV_MAP = {
    "Kapanış": "data/endeks_kapanış.csv",
    "Yüksek": "data/endeks_yüksek.csv",
    "Düşük": "data/endeks_düşük.csv",
}
MAX_SATIR = 510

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


def csv_oku(csv_path: str) -> pd.DataFrame:
    if not os.path.exists(csv_path):
        return pd.DataFrame().set_index(pd.Index([], name="Tarih"))

    df = pd.read_csv(csv_path, encoding="utf-8", dtype=str)
    if df.empty:
        return pd.DataFrame().set_index(pd.Index([], name="Tarih"))

    tarih_col = "Tarih" if "Tarih" in df.columns else df.columns[0]
    parsed = pd.to_datetime(df[tarih_col].astype(str).str.strip(), format="%d.%m.%Y", errors="coerce")
    df = df[parsed.notna()].copy()
    df[tarih_col] = parsed[parsed.notna()].dt.strftime("%d.%m.%Y")
    df = df.drop_duplicates(subset=[tarih_col], keep="last").set_index(tarih_col)
    df.index.name = "Tarih"
    df.columns = [str(c).strip().upper() for c in df.columns]
    return df

def zip_son_gun_oku(url: str = ZIP_URL, retries: int = 3, delay: float = 1.5) -> tuple[str, dict[str, dict[str, float]]]:
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=20)
            resp.raise_for_status()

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
                    raise ValueError("CSV decode edilemedi.")

                sep = ";" if metin.count(";") > metin.count(",") else ","
                df = pd.read_csv(io.StringIO(metin), sep=sep, dtype=str)

                if df.shape[1] > 1 and str(df.iloc[0, 1]).strip().upper() in {"INDEX CODE", "ENDEKS KODU"}:
                    df = df.iloc[1:].copy()

                cols = {c.strip().upper(): c for c in df.columns}
                c_kod = next((v for k, v in cols.items() if "ENDEKS KODU" in k or "INDEX CODE" in k), df.columns[1])
                c_kur = next((v for k, v in cols.items() if "KUR TURU" in k or "CURRENCY" in k), None)
                c_tar = next((v for k, v in cols.items() if "TARIH" in k or "TARİH" in k or "DATE" in k), None)
                c_kap = next((v for k, v in cols.items() if "KAPANIS" in k or "KAPANIŞ" in k or "CLOSING" in k), None)
                c_dus = next((v for k, v in cols.items() if "EN DUSUK" in k or "EN DÜŞÜK" in k or "LOWEST" in k), None)
                c_yuk = next((v for k, v in cols.items() if "EN YUKSEK" in k or "EN YÜKSEK" in k or "HIGHEST" in k), None)

                df = df[df[c_kur].astype(str).str.strip().str.upper() == "TRY"].copy()
                tarih_dt = pd.to_datetime(df[c_tar].astype(str).str.strip(), dayfirst=True, errors="coerce")
                df = df[tarih_dt.notna()].copy()
                tarih_dt = tarih_dt.loc[df.index]

                son_tarih = tarih_dt.max().strftime("%d.%m.%Y")
                df_gun = df[tarih_dt.dt.strftime("%d.%m.%Y") == son_tarih]

                kayit: dict[str, dict[str, float]] = {}
                for _, row in df_gun.iterrows():
                    kod = str(row.get(c_kod, "")).strip().upper()
                    if not kod:
                        continue
                    kap = temizle_sayi(row.get(c_kap))
                    dus = temizle_sayi(row.get(c_dus)) if c_dus else kap
                    yuk = temizle_sayi(row.get(c_yuk)) if c_yuk else kap
                    kayit[kod] = {"Kapanış": kap, "Düşük": dus, "Yüksek": yuk}

                return son_tarih, kayit
        except (requests.RequestException, zipfile.BadZipFile):
            if attempt == retries:
                raise
            time.sleep(delay * attempt)


def csv_kaydet(csv_path: str, df: pd.DataFrame):
    os.makedirs(os.path.dirname(os.path.abspath(csv_path)), exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        newline="",
        dir=os.path.dirname(os.path.abspath(csv_path)),
        prefix=".tmp_",
        suffix=".csv",
        delete=False,
    ) as tmp:
        tmp_path = tmp.name
        df.to_csv(tmp, index=True, lineterminator="\n")
    os.replace(tmp_path, csv_path)


def main():
    son_tarih, kayit = zip_son_gun_oku(ZIP_URL)
    dt_zip = pd.to_datetime(son_tarih, format="%d.%m.%Y")

    for sayfa, yol in CSV_MAP.items():
        df = csv_oku(yol)

        if not df.empty:
            dt_csv_max = pd.to_datetime(df.index, format="%d.%m.%Y").max()
            if dt_zip <= dt_csv_max:
                print(f"⏭️ {yol} zaten güncel ({dt_csv_max.strftime('%d.%m.%Y')}), dokunulmadı.")
                continue

        kodlar = sorted(set(df.columns) | set(kayit.keys()))
        df = df.reindex(columns=kodlar)

        satir = {
            kod: (repr(float(kayit[kod][sayfa])) if kayit.get(kod, {}).get(sayfa) is not None else "")
            for kod in kodlar
        }
        df.loc[son_tarih] = satir

        dt = pd.to_datetime(df.index, format="%d.%m.%Y")
        df = df.assign(_dt=dt).sort_values("_dt", ascending=False).drop(columns=["_dt"]).iloc[:MAX_SATIR]
        df.index.name = "Tarih"

        csv_kaydet(yol, df)
        print(f"✅ {yol} -> {son_tarih} (satır: {len(df)})")


if __name__ == "__main__":
    main()
