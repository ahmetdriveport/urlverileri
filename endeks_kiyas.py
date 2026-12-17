#!/usr/bin/env python3
import os
import numpy as np
import pandas as pd

path_hisse = "fiyat.xlsx"
path_endeks = "main_indis_fiyat.xlsx"
path_sektor = "sektorpazar_in/sektorpazar.xlsx"
output_path = "endeks_kiyas.xlsx"

df_hisse = pd.read_excel(path_hisse, sheet_name="Kapanış", decimal=",")
df_endeks = pd.read_excel(path_endeks, sheet_name="Kapanış", decimal=",")
df_sektor_map = pd.read_excel(path_sektor, sheet_name="SektorPazar")

df_hisse["Tarih"] = pd.to_datetime(df_hisse["Tarih"], dayfirst=True, errors="coerce")
df_endeks["Tarih"] = pd.to_datetime(df_endeks["Tarih"], dayfirst=True, errors="coerce")

for c in df_hisse.columns:
    if c != "Tarih":
        df_hisse[c] = pd.to_numeric(df_hisse[c], errors="coerce")
for c in df_endeks.columns:
    if c != "Tarih":
        df_endeks[c] = pd.to_numeric(df_endeks[c], errors="coerce")


def scale_series_0_100(series: pd.Series) -> pd.Series:
    """Bir seriyi kendi min-max aralığına göre 0-100 ölçekler."""
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if valid.empty:
        return pd.Series([""] * len(series), index=series.index)

    min_val = valid.min()
    max_val = valid.max()
    if pd.isna(min_val) or pd.isna(max_val) or max_val == min_val:
        return pd.Series([""] * len(series), index=series.index)

    scaled = ((num - min_val) / (max_val - min_val)) * 100.0
    return scaled.apply(lambda x: round(float(x), 2) if pd.notna(x) else "")


# 1. hisse vs xu100 (Hisse / XU100 * 10000 -> her hisse sütunu 0-100 ölçekli)
df_xu100 = df_endeks[["Tarih", "XU100"]]
df_merge = pd.merge(df_hisse, df_xu100, on="Tarih", how="inner")

calc_dict = {}
for c in df_hisse.columns:
    if c != "Tarih":
        calc_dict[c] = (df_merge[c] / df_merge["XU100"]) * 10000

df_kiyas = pd.concat([df_merge[["Tarih"]], pd.DataFrame(calc_dict)], axis=1)

df_kiyas_out = pd.DataFrame()
df_kiyas_out["Tarih"] = pd.to_datetime(df_kiyas["Tarih"], errors="coerce").dt.strftime("%d.%m.%Y")
for c in df_kiyas.columns[1:]:
    df_kiyas_out[c] = scale_series_0_100(df_kiyas[c])

# 2. hisse vs sektor (Hisse / Sektör Endeksi * 10000 -> her hisse sütunu 0-100 ölçekli)
sektor_map = dict(zip(df_sektor_map["Hisse"], df_sektor_map["Sektör"]))
calc_sektor = {}
for c in df_hisse.columns:
    if c != "Tarih" and c in sektor_map:
        s = sektor_map[c]
        if s in df_endeks.columns:
            df_m = pd.merge(
                df_hisse[["Tarih", c]],
                df_endeks[["Tarih", s]],
                on="Tarih",
                how="inner",
            )
            aligned_h = pd.merge(df_hisse[["Tarih"]], df_m[["Tarih", c]], on="Tarih", how="left")
            aligned_s = pd.merge(df_hisse[["Tarih"]], df_m[["Tarih", s]], on="Tarih", how="left")
            calc_sektor[c] = (aligned_h[c] / aligned_s[s]) * 10000
        else:
            calc_sektor[c] = np.nan

df_sektor_kiyas = pd.concat([df_hisse[["Tarih"]], pd.DataFrame(calc_sektor)], axis=1)

df_sektor_kiyas_out = pd.DataFrame()
df_sektor_kiyas_out["Tarih"] = pd.to_datetime(
    df_sektor_kiyas["Tarih"], errors="coerce"
).dt.strftime("%d.%m.%Y")
for c in df_sektor_kiyas.columns[1:]:
    df_sektor_kiyas_out[c] = scale_series_0_100(df_sektor_kiyas[c])

# 3. sektor vs XU100 (Endeks / XU100 * 100 -> her endeks sütunu 0-100 ölçekli)
calc_sektorxu = {}
for s in df_endeks.columns:
    if s != "Tarih":
        if s == "XU100":
            calc_sektorxu[s] = pd.Series([100.0] * len(df_endeks))
        else:
            calc_sektorxu[s] = (df_endeks[s] / df_endeks["XU100"]) * 100

df_sektorxu = pd.concat([df_endeks[["Tarih"]], pd.DataFrame(calc_sektorxu)], axis=1)

df_sektorxu_out = pd.DataFrame()
df_sektorxu_out["Tarih"] = pd.to_datetime(
    df_sektorxu["Tarih"], errors="coerce"
).dt.strftime("%d.%m.%Y")
for c in df_sektorxu.columns[1:]:
    df_sektorxu_out[c] = scale_series_0_100(df_sektorxu[c])


# 4. hisse konum 0-100
def create_lastdate_long(df_k, df_sk):
    df_k_work = df_k.copy()
    df_sk_work = df_sk.copy()
    df_k_work["Tarih_str"] = pd.to_datetime(df_k_work["Tarih"], errors="coerce").dt.strftime("%d.%m.%Y")
    df_sk_work["Tarih_str"] = pd.to_datetime(df_sk_work["Tarih"], errors="coerce").dt.strftime("%d.%m.%Y")

    latest_date = pd.to_datetime(df_k["Tarih"], errors="coerce").max()
    latest_str = latest_date.strftime("%d.%m.%Y")
    records = []
    hisse_list = [c for c in df_k.columns if c != "Tarih"]

    for col in hisse_list:
        series_xu = pd.to_numeric(df_k_work[col], errors="coerce").dropna()
        row_xu = df_k_work.loc[df_k_work["Tarih_str"] == latest_str, col]
        val_today_xu = (
            pd.to_numeric(row_xu.values[0], errors="coerce")
            if not series_xu.empty and not row_xu.empty
            else np.nan
        )

        if col in df_sk_work.columns:
            series_sec = pd.to_numeric(df_sk_work[col], errors="coerce").dropna()
            row_sec = df_sk_work.loc[df_sk_work["Tarih_str"] == latest_str, col]
            val_today_sec = (
                pd.to_numeric(row_sec.values[0], errors="coerce")
                if not series_sec.empty and not row_sec.empty
                else np.nan
            )
        else:
            series_sec = pd.Series(dtype=float)
            val_today_sec = np.nan

        min_xu, max_xu = (series_xu.min(), series_xu.max()) if not series_xu.empty else (np.nan, np.nan)
        min_sec, max_sec = (series_sec.min(), series_sec.max()) if not series_sec.empty else (np.nan, np.nan)

        if pd.isna(val_today_xu) or pd.isna(min_xu) or pd.isna(max_xu) or max_xu == min_xu:
            konum_xu = ""
        else:
            konum_xu = round(float((val_today_xu - min_xu) / (max_xu - min_xu) * 100), 2)

        if pd.isna(val_today_sec) or pd.isna(min_sec) or pd.isna(max_sec) or max_sec == min_sec:
            konum_sec = ""
        else:
            konum_sec = round(float((val_today_sec - min_sec) / (max_sec - min_sec) * 100), 2)

        records.append([latest_str, col, konum_xu, konum_sec])

    return pd.DataFrame(records, columns=["Tarih", "Hisse Kodu", "XU100 Konum", "Sektör Konum"])


df_last = create_lastdate_long(df_kiyas, df_sektor_kiyas)


# 5. endeks konum 0-100
def create_lastdate_endeks(df_sx):
    df_work = df_sx.copy()
    df_work["Tarih_dt"] = pd.to_datetime(df_work["Tarih"], errors="coerce")
    latest_date = df_work["Tarih_dt"].max()
    latest_str = latest_date.strftime("%d.%m.%Y")

    records = []
    for col in df_work.columns:
        if col in ["Tarih", "Tarih_dt"]:
            continue

        series = pd.to_numeric(df_work[col], errors="coerce").dropna()
        if series.empty:
            continue

        today_vals = pd.to_numeric(
            df_work.loc[df_work["Tarih_dt"] == latest_date, col],
            errors="coerce",
        ).dropna()
        val_today = today_vals.iloc[0] if not today_vals.empty else np.nan
        min_val, max_val = series.min(), series.max()

        if col == "XU100":
            konum = 100.0
        elif pd.isna(val_today) or max_val == min_val:
            konum = ""
        elif val_today == max_val:
            konum = 100.0
        else:
            konum = round(float((val_today - min_val) / (max_val - min_val) * 100), 2)

        records.append([latest_str, col, konum])

    return pd.DataFrame(records, columns=["Tarih", "Endeks Kodu", "Konum 0-100"])


df_endeks_last = create_lastdate_endeks(df_sektorxu)

out_dir = os.path.dirname(output_path)
if out_dir:
    os.makedirs(out_dir, exist_ok=True)

with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
    df_kiyas_out.to_excel(writer, sheet_name="hisse vs xu100", index=False)
    df_sektor_kiyas_out.to_excel(writer, sheet_name="hisse vs sektor", index=False)
    df_sektorxu_out.to_excel(writer, sheet_name="sektor vs XU100", index=False)
    df_last.to_excel(writer, sheet_name="hisse konum 0-100", index=False)
    df_endeks_last.to_excel(writer, sheet_name="endeks konum 0-100", index=False)

print(f"Artifact yazıldı: {output_path}")
