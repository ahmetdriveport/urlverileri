import os
import tempfile
import traceback
import numpy as np
import pandas as pd
from openpyxl.utils import get_column_letter

IN_XLSX = os.environ.get("ENDEKS_XLSX", "endeks_fiyat.xlsx")
OUT_XLSX = os.environ.get("ENDEKS_GETIRI_XLSX", "endeks_getiri.xlsx")


def parse_sayi(val):
    if val is None or pd.isna(val):
        return np.nan
    if isinstance(val, (int, float, np.number)):
        return float(val)

    txt = str(val).strip()
    if not txt or txt.lower() in {"nan", "none"}:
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


def find_nearest_open(series, target_date):
    valid = series.index[series.index <= target_date]
    return valid.max() if len(valid) > 0 else None


def safe_div(a, b):
    if a is None or b is None or pd.isna(a) or pd.isna(b) or b == 0:
        return np.nan
    return (a / b - 1) * 100


def compute_returns(df, col, today, today_str):
    s = df.set_index("Tarih")[col].sort_index()
    if s.index.has_duplicates:
        s = s[~s.index.duplicated(keep="last")]

    if today not in s.index or pd.isna(s.loc[today]):
        return [today_str, col] + [np.nan] * 9

    fiyat_today = float(s.loc[today])
    pos = s.index.get_loc(today)
    if isinstance(pos, slice):
        pos = pos.stop - 1

    daily = safe_div(fiyat_today, s.iloc[pos - 1]) if pos > 0 else np.nan

    for label, offset in [
        ("weekly", pd.DateOffset(weeks=1)),
        ("monthly", pd.DateOffset(months=1)),
        ("semi", pd.DateOffset(months=6)),
        ("yearly", pd.DateOffset(years=1)),
    ]:
        dt = find_nearest_open(s, today - offset)
        val = safe_div(fiyat_today, s.loc[dt]) if dt is not None else np.nan
        if label == "weekly":
            weekly = val
        elif label == "monthly":
            monthly = val
        elif label == "semi":
            semi = val
        else:
            yearly = val

    year_start = today - pd.DateOffset(years=1)
    mask = (s.index >= year_start) & (s.index <= today)
    sub = s.loc[mask].dropna()
    if sub.empty:
        year_low, year_high, max_gain_loss = np.nan, np.nan, np.nan
    else:
        year_low = float(sub.min())
        year_high = float(sub.max())
        low_date = sub.idxmin()
        high_date = sub.idxmax()
        if year_low == 0 or year_high == 0:
            max_gain_loss = np.nan
        else:
            max_gain_loss = (
                (year_high / year_low - 1) * 100
                if low_date < high_date
                else (year_low / year_high - 1) * 100
            )

    return [
        today_str,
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


def xlsx_atomik_kaydet(out_xlsx: str, returns_table: pd.DataFrame, columns: list[str]):
    klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=klasor, prefix=".tmp_", suffix=".xlsx", delete=False
    ) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
            returns_table.to_excel(writer, index=False, sheet_name="Sheet1")
            ws = writer.sheets["Sheet1"]
            for idx, col in enumerate(columns, start=1):
                letter = get_column_letter(idx)
                if col in {"Fiyat", "Yıl Düşük", "Yıl Yüksek"}:
                    fmt = "#,##0.00"
                elif col in columns[3:]:
                    fmt = "0.00"
                else:
                    fmt = None
                if fmt:
                    for row_idx in range(2, len(returns_table) + 2):
                        cell = ws.cell(row=row_idx, column=idx)
                        if cell.value is not None:
                            cell.number_format = fmt
                ws.column_dimensions[letter].width = max(len(col) + 4, 14)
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
        hedef_sayfa = "Kapanış" if "Kapanış" in xls.sheet_names else xls.sheet_names[0]
        df = pd.read_excel(xls, sheet_name=hedef_sayfa)
        if "Tarih" not in df.columns:
            df = df.rename(columns={df.columns[0]: "Tarih"})

        for col in df.columns:
            if col != "Tarih":
                df[col] = df[col].map(parse_sayi)

        df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
        df = df.dropna(subset=["Tarih"]).sort_values("Tarih")
        if df.empty:
            raise ValueError(f"{IN_XLSX} ({hedef_sayfa}) içinde geçerli tarih satırı bulunamadı.")

        today = df["Tarih"].max()
        today_str = today.strftime("%d.%m.%Y")

        columns = [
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
        ]
        results = {
            col: compute_returns(df, col, today, today_str)
            for col in df.columns
            if col != "Tarih"
        }
        returns_table = pd.DataFrame.from_dict(results, orient="index", columns=columns)

        for c in columns[2:]:
            returns_table[c] = pd.to_numeric(returns_table[c], errors="coerce").round(2)

        returns_table.reset_index(drop=True, inplace=True)
        xlsx_atomik_kaydet(OUT_XLSX, returns_table, columns)
        print(f"✅ {OUT_XLSX} yazıldı (kaynak: {IN_XLSX} / {hedef_sayfa})")
    except Exception as e:
        print(f"❌ {OUT_XLSX} yazılamadı: {e}")
        print(traceback.format_exc())


if __name__ == "__main__":
    main()
