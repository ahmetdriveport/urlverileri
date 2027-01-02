import os

import numpy as np
import pandas as pd
from tarih_ayar import secili_tarihleri_bul

IN_XLSX = os.environ.get("IN_XLSX", "ziraat_dikeytablo.xlsx")
OUT_XLSX = os.environ.get("OUT_XLSX", "ziraat_yataytablo.xlsx")

df_dates = pd.read_csv("data/dates.csv", encoding="utf-8")
codes = df_dates.iloc[:, 1].dropna().astype(str).str.strip().str.upper().tolist()
tarih_list = df_dates.iloc[:, 0].dropna().astype(str).str.strip().tolist()
master_dates = secili_tarihleri_bul(tarih_list)

if not os.path.exists(IN_XLSX):
    raise FileNotFoundError(f"❌ {IN_XLSX} bulunamadı. Önce vert script çalışmalı.")

df_src = pd.read_excel(IN_XLSX, engine="openpyxl")
df_src.columns = df_src.columns.str.strip()
df_src["Hisse_Kodu"] = df_src["Hisse_Kodu"].astype(str).str.strip().str.upper()
df_src["Tarih"] = pd.to_datetime(df_src["Tarih"].astype(str), format="%d.%m.%Y", errors="coerce")

latest_values, pivot_tables = {}, {}


def create_pivot(df, col, dtype="int"):
    p = pd.pivot_table(df, index="Tarih", columns="Hisse_Kodu", values=col, aggfunc="first")
    p = p.reindex(pd.to_datetime(master_dates, dayfirst=True))
    for c in codes:
        if c not in p.columns:
            p[c] = np.nan
    p = p[codes].ffill().replace([np.inf, -np.inf], pd.NA)
    if dtype == "int":
        p = p.round().astype("Int64")
    elif dtype == "float2":
        p = p.round(2).astype(float)
    elif dtype == "float5":
        p = p.round(5).astype(float)
    last = p.tail(1)
    latest_values[col] = {"Tarih": last.index[0].strftime("%d.%m.%Y"), "Veriler": last.iloc[0].to_dict()}
    out = p.reset_index().rename(columns={"index": "Tarih"})
    out["Tarih"] = pd.to_datetime(out["Tarih"], errors="coerce")
    out = out.sort_values("Tarih", ascending=False)
    out["Tarih"] = out["Tarih"].dt.strftime("%d.%m.%Y")
    pivot_tables[col] = out


# Kaldırılan sütunların pivotları oluşturulmuyor
for col, dtype in [
    ("Ozkaynak", "int"),
    ("Sermaye", "int"),
    ("Aktifler", "int"),
    ("Netborc", "int"),
    ("Yillik_Kar", "int"),
]:
    create_pivot(df_src, col, dtype)

# 🔹 Pd/Fk hesaplamaları horizontal aşamada pivotlardan yapılacak
sermaye_last = latest_values["Sermaye"]["Veriler"]  # her hisse için en güncel sermaye
ozkaynak_pivot = pivot_tables["Ozkaynak"].set_index("Tarih")
yillikkar_pivot = pivot_tables["Yillik_Kar"].set_index("Tarih")

# Pd_Carpan pivotu
pd_carpan = ozkaynak_pivot.copy()
for h in codes:
    sermaye_val = sermaye_last.get(h, np.nan)
    pd_carpan[h] = np.where(
        (ozkaynak_pivot[h].notna()) & (ozkaynak_pivot[h] != 0),
        (sermaye_val / ozkaynak_pivot[h]).round(5),
        np.nan,
    )
pd_carpan = pd_carpan.reset_index().copy()
pd_carpan["Tarih"] = pd.to_datetime(pd_carpan["Tarih"], dayfirst=True, errors="coerce").dt.strftime("%d.%m.%Y")
pivot_tables["Pd_Carpan"] = pd_carpan
latest_values["Pd_Carpan"] = {"Tarih": pd_carpan.iloc[0]["Tarih"], "Veriler": pd_carpan.iloc[0].to_dict()}

# Fk_Carpan pivotu
fk_carpan = yillikkar_pivot.copy()
for h in codes:
    sermaye_val = sermaye_last.get(h, np.nan)
    fk_carpan[h] = np.where(
        (yillikkar_pivot[h].notna()) & (yillikkar_pivot[h] != 0),
        (sermaye_val / yillikkar_pivot[h]).round(5),
        np.nan,
    )
fk_carpan = fk_carpan.reset_index().copy()
fk_carpan["Tarih"] = pd.to_datetime(fk_carpan["Tarih"], dayfirst=True, errors="coerce").dt.strftime("%d.%m.%Y")
pivot_tables["Fk_Carpan"] = fk_carpan
latest_values["Fk_Carpan"] = {"Tarih": fk_carpan.iloc[0]["Tarih"], "Veriler": fk_carpan.iloc[0].to_dict()}


def safe(x):
    return (
        ""
        if pd.isna(x) or (isinstance(x, float) and np.isinf(x))
        else (round(float(x), 5) if isinstance(x, float) else int(x) if isinstance(x, int) else str(x))
    )


artifact = OUT_XLSX
with pd.ExcelWriter(artifact, engine="openpyxl") as w:
    for name, df in pivot_tables.items():
        df.to_excel(w, sheet_name=name[:30], index=False)

    # 🔹 Son_Tarihli_Oranlar sheet pivotlardan son satır mantığıyla hazırlanıyor
    rows = []
    last_date = latest_values["Sermaye"]["Tarih"]
    for h in codes:
        rows.append([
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
    pd.DataFrame(
        rows,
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
    ).to_excel(w, sheet_name="Son_Tarihli_Oranlar", index=False)

print("✅ Artifact oluşturuldu:", artifact)
