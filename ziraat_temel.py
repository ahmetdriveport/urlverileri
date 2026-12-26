import os
import tempfile
from datetime import datetime
from io import BytesIO

import numpy as np
import pandas as pd
import requests
from tarih_ayar import secili_tarihleri_bul

BASE_URL = os.environ.get("PDFK")
OUT_XLSX = "ziraat_temel_veri.xlsx"
DATA_COLS = ["Ozkaynak", "Sermaye", "Aktifler", "Netborc", "Yillik_Kar"]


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


def safe(x):
    if pd.isna(x) or (isinstance(x, float) and np.isinf(x)):
        return ""
    if isinstance(x, (float, np.floating)):
        return round(float(x), 5)
    if isinstance(x, (int, np.integer)):
        return int(x)
    return str(x)


def create_pivot(df, col, codes, master_dt, dtype="int"):
    p = pd.pivot_table(df, index="Tarih", columns="Hisse_Kodu", values=col, aggfunc="first")
    p = p.reindex(master_dt)
    for c in codes:
        if c not in p.columns:
            p[c] = np.nan
    p = p[codes].ffill().replace([np.inf, -np.inf], pd.NA)
    if dtype == "int":
        p = p.round().astype("Int64")
    elif dtype == "float5":
        p = p.round(5).astype(float)

    last = p.tail(1)
    latest = {
        "Tarih": last.index[0].strftime("%d.%m.%Y"),
        "Veriler": last.iloc[0].to_dict(),
    }
    out = p.reset_index().rename(columns={"index": "Tarih"})
    out["Tarih"] = pd.to_datetime(out["Tarih"], errors="coerce")
    out = out.sort_values("Tarih", ascending=False)
    out["Tarih"] = out["Tarih"].dt.strftime("%d.%m.%Y")
    return out, latest


def main():
    if not BASE_URL:
        raise ValueError("PDFK ortam değişkeni tanımlı değil.")

    df_dates = pd.read_csv("data/dates.csv", encoding="utf-8")
    tarih_list = df_dates.iloc[:, 0].dropna().astype(str).str.strip().tolist()
    codes = df_dates.iloc[:, 1].dropna().astype(str).str.strip().str.upper().tolist()
    hedef_set = set(codes)
    master_dates = secili_tarihleri_bul(tarih_list)
    master_dt = pd.to_datetime(master_dates, dayfirst=True)

    dfs = []
    for d in master_dates:
        url = f"{BASE_URL}/ZRY Göstergeler-{datetime.strptime(d, '%d.%m.%Y').strftime('%Y_%m_%d')}.xlsx"
        try:
            df = parse_excel(url, d, hedef_set)
            if not df.empty:
                dfs.append(df)
        except Exception as e:
            print(f"Excel okunamadı ({d}): {e}")

    if not dfs:
        raise ValueError("Hiç veri bulunamadı, ziraat_temel_veri.xlsx oluşturulamadı.")

    df_src = pd.concat(dfs, ignore_index=True)
    df_src["Hisse_Kodu"] = df_src["Hisse_Kodu"].str.strip().str.upper()
    df_src = df_src[df_src["Hisse_Kodu"].isin(hedef_set)].drop_duplicates(
        subset=["Tarih", "Hisse_Kodu"]
    )

    for col in DATA_COLS:
        df_src[col] = pd.to_numeric(df_src[col], errors="coerce") * 1_000_000

    df_src["Tarih"] = pd.to_datetime(df_src["Tarih"], format="%d.%m.%Y", errors="coerce")

    latest_values, pivot_tables = {}, {}
    for col in DATA_COLS:
        out, latest = create_pivot(df_src, col, codes, master_dt, dtype="int")
        pivot_tables[col] = out
        latest_values[col] = latest

    sermaye_last = latest_values["Sermaye"]["Veriler"]
    for src_col, out_name in [("Ozkaynak", "Pd_Carpan"), ("Yillik_Kar", "Fk_Carpan")]:
        src_pivot = pivot_tables[src_col].set_index("Tarih").copy()
        carpan = src_pivot.copy()
        for h in codes:
            s_val = sermaye_last.get(h, np.nan)
            denom = pd.to_numeric(src_pivot[h], errors="coerce")
            carpan[h] = np.where(
                denom.notna() & (denom != 0) & pd.notna(s_val),
                (float(s_val) / denom).round(5),
                np.nan,
            )
        carpan = carpan.reset_index()
        carpan["Tarih"] = pd.to_datetime(
            carpan["Tarih"], dayfirst=True, errors="coerce"
        ).dt.strftime("%d.%m.%Y")
        pivot_tables[out_name] = carpan
        latest_values[out_name] = {
            "Tarih": carpan.iloc[0]["Tarih"],
            "Veriler": carpan.iloc[0].to_dict(),
        }

    df_vert = df_src.sort_values(
        by=["Tarih", "Hisse_Kodu"], ascending=[False, True]
    ).reset_index(drop=True)
    df_vert["Tarih"] = df_vert["Tarih"].dt.strftime("%d.%m.%Y")

    last_date = latest_values["Sermaye"]["Tarih"]
    son_rows = []
    for h in codes:
        son_rows.append([
            last_date,
            h,
            safe(latest_values["Pd_Carpan"]["Veriler"].get(h, "")),
            safe(latest_values["Fk_Carpan"]["Veriler"].get(h, "")),
            safe(latest_values["Sermaye"]["Veriler"].get(h, "")),
            safe(latest_values["Ozkaynak"]["Veriler"].get(h, "")),
            safe(latest_values["Aktifler"]["Veriler"].get(h, "")),
            safe(latest_values["Netborc"]["Veriler"].get(h, "")),
            safe(latest_values["Yillik_Kar"]["Veriler"].get(h, "")),
        ])
    df_son = pd.DataFrame(
        son_rows,
        columns=[
            "Tarih",
            "Hisse_Kodu",
            "Pd_Carpan",
            "Fk_Carpan",
            "Sermaye",
            "Ozkaynak",
            "Aktifler",
            "Netborc",
            "Yillik_Kar",
        ],
    )

    with tempfile.NamedTemporaryFile(dir=".", prefix=".tmp_", suffix=".xlsx", delete=False) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl") as w:
            for name, df in pivot_tables.items():
                df.to_excel(w, sheet_name=name[:31], index=False)
            df_son.to_excel(w, sheet_name="Son_Tarihli_Oranlar", index=False)
            df_vert.to_excel(w, sheet_name="Ham_Vert", index=False)
        os.replace(tmp_path, OUT_XLSX)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise

    print(f"✅ Artifact oluşturuldu: {OUT_XLSX}")


if __name__ == "__main__":
    main()
