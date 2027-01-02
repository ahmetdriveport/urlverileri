import os
from datetime import datetime
from io import BytesIO

import numpy as np
import pandas as pd
import requests
from tarih_ayar import secili_tarihleri_bul

BASE_URL = os.environ.get("PDFK")
PREV_XLSX = os.environ.get("ONCEKI_PDFK_XLSX", "prev_in/ziraat_dikeytablo.xlsx")
OUT_XLSX = os.environ.get("OUT_XLSX", "ziraat_dikeytablo.xlsx")
BILANCO_COLS = ["Ozkaynak", "Sermaye", "Aktifler", "Netborc", "Yillik_Kar"]


def parse_excel(url, tarih, hedef):
    r = requests.get(url, timeout=15)
    r.raise_for_status()
    df = pd.read_excel(BytesIO(r.content), header=None)
    rows = []
    for j in range(len(df)):
        kod = str(df.iat[j, 1]).strip().upper()
        if not kod or kod == "NAN" or kod not in hedef:
            continue
        rows.append({
            "Tarih": tarih,
            "Hisse_Kodu": kod,
            "Ozkaynak": df.iat[j, 7],
            "Sermaye": df.iat[j, 8],
            "Aktifler": df.iat[j, 9],
            "Netborc": df.iat[j, 14],
            "Yillik_Kar": df.iat[j, 17],
        })
    return pd.DataFrame(rows)


def parse_sayi_ham(val):
    if val is None or pd.isna(val):
        return np.nan
    if isinstance(val, (int, float, np.number)):
        return float(val)
    txt = str(val).strip()
    if not txt or txt.lower() in {"nan", "none", ""}:
        return np.nan
    try:
        return float(txt)
    except Exception:
        return np.nan


def onceki_artifact_oku(path):
    if not path or not os.path.exists(path):
        return pd.DataFrame(columns=["Tarih_dt", "Hisse_Kodu"] + BILANCO_COLS), set()

    df_prev = pd.read_excel(path, engine="openpyxl")
    if df_prev.empty or "Tarih" not in df_prev.columns or "Hisse_Kodu" not in df_prev.columns:
        return pd.DataFrame(columns=["Tarih_dt", "Hisse_Kodu"] + BILANCO_COLS), set()

    df_prev = df_prev.copy()
    df_prev["Tarih_dt"] = pd.to_datetime(df_prev["Tarih"], format="%d.%m.%Y", errors="coerce")
    df_prev["Hisse_Kodu"] = df_prev["Hisse_Kodu"].astype(str).str.strip().str.upper()
    onceki_hisseler = set(df_prev["Hisse_Kodu"].dropna().unique()) - {"", "NAN", "NONE"}

    for col in BILANCO_COLS:
        if col not in df_prev.columns:
            df_prev[col] = np.nan
        df_prev[col] = df_prev[col].map(parse_sayi_ham) / 1_000_000.0

    df_prev = df_prev.dropna(subset=["Tarih_dt"]).drop_duplicates(
        subset=["Tarih_dt", "Hisse_Kodu"], keep="last"
    )
    return df_prev[["Tarih_dt", "Hisse_Kodu"] + BILANCO_COLS], onceki_hisseler


def main():
    if not BASE_URL:
        raise ValueError("❌ PDFK ortam değişkeni tanımlı değil.")

    df_dates = pd.read_csv("data/dates.csv", encoding="utf-8")
    # 1. sütun (iloc[:, 0]): tarihler | 2. sütun (iloc[:, 1]): hisse kodları
    tarih_list = df_dates.iloc[:, 0].dropna().astype(str).str.strip().tolist()
    codes = sorted(
        set(df_dates.iloc[:, 1].dropna().astype(str).str.strip().str.upper().tolist())
    )
    codes_set = set(codes)

    secili = secili_tarihleri_bul(tarih_list)
    secili_dt = [datetime.strptime(d, "%d.%m.%Y") for d in secili]
    secili_dt_set = set(secili_dt)

    df_prev, onceki_hisseler = onceki_artifact_oku(PREV_XLSX)

    if df_prev.empty:
        tam_yeniden_cek = True
        sebep = "önceki artifact yok veya boş"
    elif onceki_hisseler != codes_set:
        tam_yeniden_cek = True
        eklenen = sorted(codes_set - onceki_hisseler)
        cikarilan = sorted(onceki_hisseler - codes_set)
        sebep = f"hisse listesi değişti (eklenen: {eklenen}, çıkarılan: {cikarilan})"
    else:
        tam_yeniden_cek = False
        sebep = "hisse listesi aynı"

    if tam_yeniden_cek:
        sorgulanacak_tarihler = list(secili)
        df_prev_pencere = pd.DataFrame(columns=["Tarih_dt", "Hisse_Kodu"] + BILANCO_COLS)
    else:
        df_prev_pencere = df_prev[
            df_prev["Tarih_dt"].isin(secili_dt_set) & df_prev["Hisse_Kodu"].isin(codes_set)
        ].copy()
        mevcut_tarih_set = set(df_prev_pencere["Tarih_dt"].tolist())
        sorgulanacak_tarihler = [
            d for d, dt in zip(secili, secili_dt) if dt not in mevcut_tarih_set
        ]

    print(
        f"ℹ️ Mod: {'TAM (500 gün)' if tam_yeniden_cek else 'ARTIMLI'} ({sebep}) | "
        f"Seçili tarih: {len(secili)} | Sorgulanacak: {len(sorgulanacak_tarihler)}"
    )

    dfs_yeni = []
    for d in sorgulanacak_tarihler:
        url = f"{BASE_URL}/ZRY Göstergeler-{datetime.strptime(d, '%d.%m.%Y').strftime('%Y_%m_%d')}.xlsx"
        try:
            df = parse_excel(url, d, codes_set)
            if not df.empty:
                df = df.copy()
                df["Tarih_dt"] = pd.to_datetime(df["Tarih"], format="%d.%m.%Y", errors="coerce")
                df["Hisse_Kodu"] = df["Hisse_Kodu"].astype(str).str.strip().str.upper()
                for col in BILANCO_COLS:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
                dfs_yeni.append(df[["Tarih_dt", "Hisse_Kodu"] + BILANCO_COLS])
        except Exception as e:
            print(f"Excel okunamadı ({d}) -> ffill ile kapatılacak: {e}")

    parcalar = [df_prev_pencere]
    if dfs_yeni:
        parcalar.append(pd.concat(dfs_yeni, ignore_index=True))

    df_birlesik = pd.concat(parcalar, ignore_index=True)
    if df_birlesik.empty:
        raise ValueError(f"❌ Hiç veri bulunamadı, {OUT_XLSX} oluşturulamadı.")

    df_birlesik = df_birlesik.dropna(subset=["Tarih_dt"]).drop_duplicates(
        subset=["Tarih_dt", "Hisse_Kodu"], keep="last"
    )

    # Seçili 500 günlük pencere x Hisse_Kodu tam ızgarası + ffill
    grid = pd.MultiIndex.from_product(
        [sorted(secili_dt_set), codes],
        names=["Tarih_dt", "Hisse_Kodu"],
    )
    df_final = (
        df_birlesik.set_index(["Tarih_dt", "Hisse_Kodu"])
        .reindex(grid)
        .sort_index(level=[1, 0])
    )
    df_final[BILANCO_COLS] = df_final.groupby(level=1)[BILANCO_COLS].ffill()
    df_final = df_final.reset_index()

    # Sayısal kolonları milyon bazından gerçek rakama çevir
    for col in BILANCO_COLS:
        df_final[col] = pd.to_numeric(df_final[col], errors="coerce") * 1_000_000

    # Sıralama: yeni tarih önce, aynı günde hisse A->Z
    df_final = df_final.sort_values(
        by=["Tarih_dt", "Hisse_Kodu"], ascending=[False, True], kind="mergesort"
    ).reset_index(drop=True)

    # Çıktı formatı
    df_final["Tarih"] = df_final["Tarih_dt"].dt.strftime("%d.%m.%Y")
    for col in BILANCO_COLS:
        df_final[col] = df_final[col].apply(lambda x: "" if pd.isna(x) else str(int(x)))

    out_cols = ["Tarih", "Hisse_Kodu"] + BILANCO_COLS
    df_final[out_cols].to_excel(OUT_XLSX, index=False, engine="openpyxl")
    print(f"✅ Artifact oluşturuldu: {OUT_XLSX}")


if __name__ == "__main__":
    main()
