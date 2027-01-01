import os
import tempfile
import traceback
import numpy as np
import pandas as pd

IN_XLSX = os.environ.get("HISSE_XLSX", "hisse_fiyat.xlsx")
OUT_XLSX = os.environ.get("HISSE_GETIRI_XLSX", "hisse_getiri.xlsx")
SHEET_NAME = os.environ.get("HISSE_GETIRI_SHEET", "Kapanış")


def xlsx_atomik_kaydet(out_xlsx: str, df: pd.DataFrame, sheet_name: str = "Sheet1"):
    klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=klasor, prefix=".tmp_", suffix=".xlsx", delete=False
    ) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
            df.to_excel(writer, index=False, sheet_name=sheet_name)
        os.replace(tmp_path, out_xlsx)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def main():
    try:
        if not os.path.exists(IN_XLSX):
            raise FileNotFoundError(f"Kaynak Excel bulunamadı: {IN_XLSX}")

        xls = pd.ExcelFile(IN_XLSX)
        hedef_sayfa = SHEET_NAME if SHEET_NAME in xls.sheet_names else xls.sheet_names[0]
        df = pd.read_excel(xls, sheet_name=hedef_sayfa)

        tarih_col = "Tarih" if "Tarih" in df.columns else df.columns[0]
        if tarih_col != "Tarih":
            df = df.rename(columns={tarih_col: "Tarih"})

        for col in df.columns:
            if col != "Tarih":
                df[col] = df[col].astype(str).str.replace(",", ".", regex=False).replace("", None)
                df[col] = pd.to_numeric(df[col], errors="coerce")

        df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
        df = df.dropna(subset=["Tarih"]).sort_values("Tarih")
        if df.empty:
            raise ValueError(f"{IN_XLSX} ({hedef_sayfa}) içinde geçerli tarih satırı bulunamadı.")

        today = df["Tarih"].max()
        today_str = today.strftime("%d.%m.%Y")

        def find_nearest_open(series, target_date):
            valid = series.index[series.index <= target_date]
            return valid.max() if len(valid) > 0 else None

        def safe_div(a, b):
            return np.nan if b is None or pd.isna(b) or b == 0 else (a / b - 1) * 100

        def compute_returns(df_src, col, ref_today, ref_today_str):
            s = df_src.set_index("Tarih")[col].astype(float)
            if ref_today not in s.index or pd.isna(s.loc[ref_today]):
                return [ref_today_str, col, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan]

            fiyat_today = s.loc[ref_today]
            d = find_nearest_open(s, ref_today - pd.DateOffset(days=1))
            daily = safe_div(fiyat_today, s.loc[d]) if d is not None else np.nan

            w = find_nearest_open(s, ref_today - pd.DateOffset(weeks=1))
            weekly = safe_div(fiyat_today, s.loc[w]) if w is not None else np.nan

            m = find_nearest_open(s, ref_today - pd.DateOffset(months=1))
            monthly = safe_div(fiyat_today, s.loc[m]) if m is not None else np.nan

            sm = find_nearest_open(s, ref_today - pd.DateOffset(months=6))
            semi = safe_div(fiyat_today, s.loc[sm]) if sm is not None else np.nan

            y = find_nearest_open(s, ref_today - pd.DateOffset(years=1))
            yearly = safe_div(fiyat_today, s.loc[y]) if y is not None else np.nan

            year_start = ref_today - pd.DateOffset(years=1)
            mask = (s.index >= year_start) & (s.index <= ref_today)
            if mask.sum() == 0:
                year_low, year_high, max_gain_loss = np.nan, np.nan, np.nan
            else:
                year_low, year_high = s.loc[mask].min(), s.loc[mask].max()
                low_date, high_date = s.loc[mask].idxmin(), s.loc[mask].idxmax()
                max_gain_loss = (
                    np.nan
                    if pd.isna(year_low) or pd.isna(year_high) or year_low == 0
                    else (year_high / year_low - 1) * 100
                    if low_date < high_date
                    else (year_low / year_high - 1) * 100
                )

            return [
                ref_today_str,
                col,
                fiyat_today,
                daily,
                weekly,
                monthly,
                semi,
                yearly,
                year_low,
                year_high,
                max_gain_loss,
            ]

        results = {
            col: compute_returns(df, col, today, today_str)
            for col in df.columns
            if col != "Tarih"
        }
        returns_table = pd.DataFrame.from_dict(
            results,
            orient="index",
            columns=[
                "Tarih",
                "Hisse Kodu",
                "Fiyat",
                "Günlük%",
                "Haftalık%",
                "Aylık%",
                "6 Aylık%",
                "Yıllık%",
                "Yıl Düşük",
                "Yıl Yüksek",
                "Max Kar/Zarar",
            ],
        )
        for c in returns_table.columns[2:]:
            returns_table[c] = pd.to_numeric(returns_table[c], errors="coerce").round(2)
        returns_table.reset_index(drop=True, inplace=True)

        xlsx_atomik_kaydet(OUT_XLSX, returns_table, sheet_name="Getiri")
        print(f"✅ {OUT_XLSX} yazıldı (kaynak: {IN_XLSX} / {hedef_sayfa})")
    except Exception as e:
        print(f"❌ {OUT_XLSX} yazılamadı: {e}")
        print(traceback.format_exc())


if __name__ == "__main__":
    main()
