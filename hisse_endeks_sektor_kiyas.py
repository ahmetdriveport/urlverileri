#!/usr/bin/env python3
import os
import tempfile
import traceback
import numpy as np
import pandas as pd

path_hisse = os.environ.get("HISSE_XLSX", "hisse_fiyat.xlsx")
path_endeks = os.environ.get("ENDEKS_XLSX", "endeks_fiyat.xlsx")
path_sektor = os.environ.get("SEKTOR_XLSX", "sektorpazar_in/sektorpazar.xlsx")
output_path = os.environ.get("OUT_XLSX", "hisse_pazar_sektor_dolasim.xlsx")


def parse_sayi(val):
    if val is None or pd.isna(val):
        return np.nan
    if isinstance(val, (int, float, np.number)):
        return float(val)
    txt = str(val).strip()
    if not txt or txt.lower() in {"nan", "none", ""}:
        return np.nan
    if "," in txt and "." in txt:
        if txt.rfind(",") > txt.rfind("."):
            txt = txt.replace(".", "").replace(",", ".")
        else:
            txt = txt.replace(",", "")
    elif "," in txt:
        txt = txt.replace(",", ".")
    elif txt.count(".") > 1:
        txt = txt.replace(".", "")
    try:
        return float(txt)
    except Exception:
        return np.nan


def dosya_yolu_bul(path: str) -> str:
    adaylar = [path]
    base_dir = os.path.dirname(path) or "."
    target_name = os.path.basename(path)
    if os.path.isdir(base_dir):
        for root, _, files in os.walk(base_dir):
            if target_name in files:
                adaylar.append(os.path.join(root, target_name))
    for p in adaylar:
        if os.path.exists(p):
            return p
    raise FileNotFoundError(f"Kaynak Excel bulunamadı: {path}")


def oku_fiyat_xlsx(path: str, sheet_name: str = "Kapanış") -> pd.DataFrame:
    gercek_yol = dosya_yolu_bul(path)
    xls = pd.ExcelFile(gercek_yol)
    hedef = sheet_name if sheet_name in xls.sheet_names else xls.sheet_names[0]
    df = pd.read_excel(xls, sheet_name=hedef)

    tarih_col = "Tarih" if "Tarih" in df.columns else df.columns[0]
    if tarih_col != "Tarih":
        df = df.rename(columns={tarih_col: "Tarih"})

    df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
    df = (
        df.dropna(subset=["Tarih"])
        .sort_values("Tarih", kind="mergesort")
        .drop_duplicates("Tarih", keep="last")
        .reset_index(drop=True)
    )

    rename_map = {}
    for c in df.columns:
        if c == "Tarih":
            continue
        col_norm = str(c).strip().upper()
        rename_map[c] = col_norm
        df[c] = df[c].map(parse_sayi)
    df = df.rename(columns=rename_map)
    return df


def oku_sektor_xlsx(path: str, sheet_name: str = "SektorPazar") -> pd.DataFrame:
    gercek_yol = dosya_yolu_bul(path)
    xls = pd.ExcelFile(gercek_yol)
    hedef = sheet_name if sheet_name in xls.sheet_names else xls.sheet_names[0]
    df = pd.read_excel(xls, sheet_name=hedef)
    df.columns = [str(c).strip() for c in df.columns]

    hisse_col = next((c for c in df.columns if c.lower() == "hisse"), None)
    sektor_col = next((c for c in df.columns if c.lower() in {"sektör", "sektor"}), None)
    if not hisse_col or not sektor_col:
        raise ValueError(f"SektorPazar dosyasında Hisse/Sektör sütunları bulunamadı: {list(df.columns)}")

    return df.rename(columns={hisse_col: "Hisse", sektor_col: "Sektör"})


def scale_series_0_100(series: pd.Series) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce").reset_index(drop=True)
    valid = num.dropna()
    if valid.empty:
        return pd.Series([""] * len(num))

    min_val = valid.min()
    max_val = valid.max()
    if pd.isna(min_val) or pd.isna(max_val) or max_val == min_val:
        return pd.Series([""] * len(num))

    scaled = ((num - min_val) / (max_val - min_val)) * 100.0
    return scaled.apply(lambda x: round(float(x), 2) if pd.notna(x) else "")


def format_tarih_desc(df_series: pd.DataFrame, df_scaled: pd.DataFrame) -> pd.DataFrame:
    df_s = df_series.reset_index(drop=True)
    out = df_scaled.reset_index(drop=True).copy()
    tarih_dt = pd.to_datetime(df_s["Tarih"], errors="coerce")
    out["_tarih_dt"] = tarih_dt
    out = out.sort_values("_tarih_dt", ascending=False, na_position="last", kind="mergesort")
    out["Tarih"] = out["_tarih_dt"].dt.strftime("%d.%m.%Y").fillna("")
    return out.drop(columns=["_tarih_dt"]).reset_index(drop=True)


def calc_last_konum_0_100(df_series: pd.DataFrame, col: str, latest_date: pd.Timestamp):
    if col not in df_series.columns:
        return ""
    series = pd.to_numeric(df_series[col], errors="coerce").dropna()
    if series.empty:
        return ""

    min_val, max_val = series.min(), series.max()
    if pd.isna(min_val) or pd.isna(max_val) or max_val == min_val:
        return ""

    today_vals = pd.to_numeric(
        df_series.loc[df_series["Tarih"] == latest_date, col],
        errors="coerce",
    ).dropna()
    if today_vals.empty:
        return ""

    val_today = today_vals.iloc[0]
    if pd.isna(val_today):
        return ""
    if val_today == max_val:
        return 100.0
    return round(float((val_today - min_val) / (max_val - min_val) * 100.0), 2)


def create_lastdate_long(df_k, df_sk, df_tl):
    latest_date = pd.to_datetime(df_k["Tarih"], errors="coerce").max()
    latest_str = latest_date.strftime("%d.%m.%Y") if pd.notna(latest_date) else ""
    records = []
    hisse_list = [c for c in df_k.columns if c != "Tarih"]

    for col in hisse_list:
        konum_xu = calc_last_konum_0_100(df_k, col, latest_date) if pd.notna(latest_date) else ""
        konum_sec = calc_last_konum_0_100(df_sk, col, latest_date) if pd.notna(latest_date) else ""
        konum_tl = calc_last_konum_0_100(df_tl, col, latest_date) if pd.notna(latest_date) else ""
        records.append([latest_str, col, konum_xu, konum_sec, konum_tl])

    return pd.DataFrame(
        records,
        columns=["Tarih", "Hisse Kodu", "XU100 Konum", "Sektör Konum", "TL Konum"],
    )


def create_lastdate_endeks(df_sx, df_tl_endeks):
    df_work = df_sx.copy()
    df_work["Tarih_dt"] = pd.to_datetime(df_work["Tarih"], errors="coerce")
    latest_date = df_work["Tarih_dt"].max()
    latest_str = latest_date.strftime("%d.%m.%Y") if pd.notna(latest_date) else ""

    records = []
    for col in df_work.columns:
        if col in ["Tarih", "Tarih_dt"]:
            continue

        series = pd.to_numeric(df_work[col], errors="coerce").dropna()

        if col == "XU100":
            konum = 100.0
        elif series.empty or pd.isna(latest_date):
            konum = ""
        else:
            today_vals = pd.to_numeric(
                df_work.loc[df_work["Tarih_dt"] == latest_date, col],
                errors="coerce",
            ).dropna()
            val_today = today_vals.iloc[0] if not today_vals.empty else np.nan
            min_val, max_val = series.min(), series.max()

            if pd.isna(val_today) or pd.isna(min_val) or pd.isna(max_val) or max_val == min_val:
                konum = ""
            elif val_today == max_val:
                konum = 100.0
            else:
                konum = round(float((val_today - min_val) / (max_val - min_val) * 100), 2)

        konum_tl = calc_last_konum_0_100(df_tl_endeks, col, latest_date) if pd.notna(latest_date) else ""
        records.append([latest_str, col, konum, konum_tl])

    return pd.DataFrame(records, columns=["Tarih", "Endeks Kodu", "Konum 0-100", "TL Konum"])


def xlsx_atomik_kaydet(out_path: str, sayfalar: dict[str, pd.DataFrame]):
    klasor = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=klasor, prefix=".tmp_", suffix=".xlsx", delete=False
    ) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
            for sheet_name, df in sayfalar.items():
                df.to_excel(writer, sheet_name=sheet_name, index=False)
        os.replace(tmp_path, out_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def main():
    try:
        df_hisse = oku_fiyat_xlsx(path_hisse, sheet_name="Kapanış")
        df_endeks = oku_fiyat_xlsx(path_endeks, sheet_name="Kapanış")
        df_sektor_map = oku_sektor_xlsx(path_sektor, sheet_name="SektorPazar")

        if "XU100" not in df_endeks.columns:
            raise ValueError("endeks_fiyat.xlsx içinde XU100 sütunu bulunamadı.")
        df_xu100 = df_endeks[["Tarih", "XU100"]]
        df_merge = (
            pd.merge(df_hisse, df_xu100, on="Tarih", how="inner")
            .sort_values("Tarih", kind="mergesort")
            .reset_index(drop=True)
        )

        calc_dict = {
            c: (df_merge[c] / df_merge["XU100"]) * 10000
            for c in df_hisse.columns
            if c != "Tarih"
        }
        df_kiyas = pd.concat(
            [df_merge[["Tarih"]].reset_index(drop=True), pd.DataFrame(calc_dict).reset_index(drop=True)],
            axis=1,
        )

        df_kiyas_scaled = pd.DataFrame({"Tarih": df_kiyas["Tarih"]})
        for c in df_kiyas.columns[1:]:
            df_kiyas_scaled[c] = scale_series_0_100(df_kiyas[c])
        df_kiyas_out = format_tarih_desc(df_kiyas, df_kiyas_scaled)

        sektor_map = {
            str(h).strip().upper(): str(s).strip().upper()
            for h, s in zip(df_sektor_map["Hisse"], df_sektor_map["Sektör"])
            if pd.notna(h) and pd.notna(s)
        }
        calc_sektor = {}
        for c in df_hisse.columns:
            if c != "Tarih" and c in sektor_map:
                s = sektor_map[c]
                if s in df_endeks.columns:
                    df_m = pd.merge(
                        df_hisse[["Tarih", c]],
                        df_endeks[["Tarih", s]],
                        on="Tarih",
                        how="left",
                    ).reset_index(drop=True)
                    calc_sektor[c] = (df_m[c] / df_m[s]) * 10000
                else:
                    calc_sektor[c] = pd.Series([np.nan] * len(df_hisse))

        df_sektor_kiyas = pd.concat(
            [df_hisse[["Tarih"]].reset_index(drop=True), pd.DataFrame(calc_sektor).reset_index(drop=True)],
            axis=1,
        )

        df_sektor_kiyas_scaled = pd.DataFrame({"Tarih": df_sektor_kiyas["Tarih"]})
        for c in df_sektor_kiyas.columns[1:]:
            df_sektor_kiyas_scaled[c] = scale_series_0_100(df_sektor_kiyas[c])
        df_sektor_kiyas_out = format_tarih_desc(df_sektor_kiyas, df_sektor_kiyas_scaled)

        calc_sektorxu = {}
        for s in df_endeks.columns:
            if s != "Tarih":
                if s == "XU100":
                    calc_sektorxu[s] = pd.Series([100.0] * len(df_endeks))
                else:
                    calc_sektorxu[s] = (df_endeks[s] / df_endeks["XU100"]) * 100

        df_sektorxu = pd.concat(
            [df_endeks[["Tarih"]].reset_index(drop=True), pd.DataFrame(calc_sektorxu).reset_index(drop=True)],
            axis=1,
        )

        df_sektorxu_scaled = pd.DataFrame({"Tarih": df_sektorxu["Tarih"]})
        for c in df_sektorxu.columns[1:]:
            df_sektorxu_scaled[c] = scale_series_0_100(df_sektorxu[c])
        df_sektorxu_out = format_tarih_desc(df_sektorxu, df_sektorxu_scaled)

        df_last = create_lastdate_long(df_kiyas, df_sektor_kiyas, df_hisse)
        df_endeks_last = create_lastdate_endeks(df_sektorxu, df_endeks)

        sayfalar = {
            "hisse vs xu100": df_kiyas_out,
            "hisse vs sektor": df_sektor_kiyas_out,
            "sektor vs XU100": df_sektorxu_out,
            "hisse konum 0-100": df_last,
            "endeks konum 0-100": df_endeks_last,
        }
        xlsx_atomik_kaydet(output_path, sayfalar)
        print(f"✅ Artifact yazıldı: {output_path}")
    except Exception as e:
        print(f"❌ {output_path} yazılamadı: {e}")
        print(traceback.format_exc())
        raise


if __name__ == "__main__":
    main()
