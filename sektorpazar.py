import csv
import json
import os
import time
from datetime import datetime
from io import BytesIO

import pandas as pd
import requests
from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait
from webdriver_manager.chrome import ChromeDriverManager

urls = json.loads(os.environ.get("SEKTORPAZAR"))
url_indices, url_markets, url_fd = urls["url1"], urls["url2"], urls["url3"]

df_dates = pd.read_csv("data/dates.csv")
df_sektor = pd.read_csv("data/sektor.csv")
df_pazar_map = pd.read_csv("data/pazar.csv")

hisse_list = df_dates["Hisse"].dropna().astype(str).str.strip().unique()
today = datetime.now().date()
tarih_list = pd.to_datetime(df_dates.iloc[:, 0], dayfirst=True, errors="coerce").dropna().dt.date
secili_tarih = max([d for d in tarih_list if d <= today])
tarih_str = secili_tarih.strftime("%d.%m.%Y")

df_raw = pd.read_excel(BytesIO(requests.get(url_indices, timeout=30).content), header=None)
endeks_dict = {}
cur = None
for i in range(len(df_raw) - 1):
    vals = [str(df_raw.iat[i, j]).strip() if pd.notna(df_raw.iat[i, j]) else "" for j in range(min(5, df_raw.shape[1]))]
    nxt = str(df_raw.iat[i + 1, 0]).strip() if pd.notna(df_raw.iat[i + 1, 0]) else ""
    baslik = next((v for v in vals if v.upper().startswith("BIST")), None)
    if baslik and nxt == "1":
        cur = baslik
        endeks_dict[cur] = []
        continue
    if vals and vals[0].isdigit() and cur:
        endeks_dict[cur].append(vals[1] if len(vals) > 1 else "")
df_endeks = pd.DataFrame({k: pd.Series(v) for k, v in endeks_dict.items()})

df_m = pd.read_excel(BytesIO(requests.get(url_markets, timeout=30).content), header=None)
pazar_dict = {}
cur = None
for i in range(len(df_m)):
    a = str(df_m.iat[i, 0]).strip() if pd.notna(df_m.iat[i, 0]) else ""
    b = str(df_m.iat[i, 1]).strip() if pd.notna(df_m.iat[i, 1]) else ""
    if any(x in a.upper() for x in ["PAZAR", "PİYASA"]):
        cur = a
        pazar_dict[cur] = []
        continue
    if a.isdigit() and cur:
        pazar_dict[cur].append(b)
df_pazar = pd.DataFrame({k: pd.Series(v) for k, v in pazar_dict.items()})


def parse_turkish_number(val_str):
    """Türkçe/İngilizce formatlı sayıları kayıpsız float'a çevirir."""
    if val_str is None:
        return None
    s = str(val_str).strip().replace("\u00a0", "").replace(" ", "").replace("%", "")
    if s in ("", "-"):
        return None
    try:
        if "," in s and "." in s:
            if s.rfind(",") > s.rfind("."):
                s = s.replace(".", "").replace(",", ".")
            else:
                s = s.replace(",", "")
        elif "," in s:
            s = s.replace(",", ".")
        return float(s)
    except Exception:
        return None


# --- SELENIUM ARKA PLAN TARAYICI AYARLARI ---
opts = Options()
opts.add_argument("--headless=new")
opts.add_argument("--no-sandbox")
opts.add_argument("--disable-dev-shm-usage")
opts.add_argument("--disable-gpu")
opts.add_argument("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=opts)
fd_dict = {}

try:
    driver.get(url_fd)
    WebDriverWait(driver, 20).until(
        EC.presence_of_element_located((By.TAG_NAME, "table"))
    )
    time.sleep(3)

    soup = BeautifulSoup(driver.page_source, "html.parser")
    table_element = soup.find("table")
    rows = [[td.get_text(strip=True) for td in tr.find_all(["td", "th"])] for tr in table_element.find_all("tr")]

    if rows:
        header_row = [str(h).strip() for h in rows[0]]
        idx_kod = next((i for i, h in enumerate(header_row) if "Borsa Kodu" in h), 1)
        idx_islem_goren = next((i for i, h in enumerate(header_row) if "Borsada İşlem Gören Pay Adedi" in h), 4)
        idx_c_maddesi = next((i for i, h in enumerate(header_row) if "I. C Maddesi" in h), 5)
        idx_de_maddesi = next((i for i, h in enumerate(header_row) if "I. D ve I. E" in h), 6)
        idx_lot = next((i for i, h in enumerate(header_row) if "Fiili Dolaşımdaki Pay Adedi" in h), 7)
        idx_oran = next((i for i, h in enumerate(header_row) if "Fiili Dolaşımdaki Pay Oranı" in h), 8)

        for r in rows[1:]:
            if len(r) > max(idx_kod, idx_islem_goren, idx_c_maddesi, idx_de_maddesi, idx_lot, idx_oran):
                kod = r[idx_kod].strip().upper()
                if kod:
                    islem_goren_lot = parse_turkish_number(r[idx_islem_goren])
                    c_maddesi_lot = parse_turkish_number(r[idx_c_maddesi])
                    de_maddesi_lot = parse_turkish_number(r[idx_de_maddesi])
                    dolasim_lotu = parse_turkish_number(r[idx_lot])
                    dolasim_orani = parse_turkish_number(r[idx_oran])

                    dolasim_disi_lot = (
                        (c_maddesi_lot or 0.0) + (de_maddesi_lot or 0.0)
                        if (c_maddesi_lot is not None or de_maddesi_lot is not None)
                        else None
                    )

                    fd_dict[kod] = {
                        "islem_goren": islem_goren_lot,
                        "oran": dolasim_orani,
                        "lot": dolasim_lotu,
                        "disi_lot": dolasim_disi_lot,
                    }
finally:
    driver.quit()
# --------------------------------------------

columns = [
    "Tarih", "Hisse", "Pazar", "Endeks", "Sektör",
    "İşlem Gören Lot Sayısı", "Dolaşım Oranı", "Dolaşım Lotu", "Dolaşım Dışı Lot"
]

excel_rows = []
csv_rows = []

for kod in hisse_list:
    hisse_key = kod.upper()
    if hisse_key in set(df_endeks["BIST 30"].dropna().astype(str).str.strip()):
        endeks = "XU030"
    elif hisse_key in set(df_endeks["BIST 50"].dropna().astype(str).str.strip()):
        endeks = "XU050"
    elif hisse_key in set(df_endeks["BIST 100"].dropna().astype(str).str.strip()):
        endeks = "XU100"
    else:
        endeks = ""

    sektor = ""
    for _, r in df_sektor.iterrows():
        col_name = str(r["Endeks Kolonu"]).strip()
        if col_name in df_endeks.columns and hisse_key in set(df_endeks[col_name].dropna().astype(str).str.strip()):
            sektor = str(r["Sektor Kodu"]).strip()
            break

    pazar = ""
    for _, r in df_pazar_map.iterrows():
        col_name = str(r["Pattern"]).strip()
        if col_name in df_pazar.columns and hisse_key in set(df_pazar[col_name].dropna().astype(str).str.strip()):
            pazar = str(r["Pazar Kodu"]).strip()
            break

    info = fd_dict.get(hisse_key)
    if info:
        islem_goren_num = int(round(info["islem_goren"])) if info["islem_goren"] is not None else ""
        oran_num = round(info["oran"], 2) if info["oran"] is not None else ""
        lot_num = int(round(info["lot"])) if info["lot"] is not None else ""
        disi_num = int(round(info["disi_lot"])) if info["disi_lot"] is not None else ""
        oran_csv = f"{oran_num:.2f}".replace(".", ",") if oran_num != "" else ""
    else:
        islem_goren_num = oran_num = lot_num = disi_num = ""
        oran_csv = ""

    excel_rows.append([tarih_str, kod, pazar, endeks, sektor, islem_goren_num, oran_num, lot_num, disi_num])
    csv_rows.append([tarih_str, kod, pazar, endeks, sektor, islem_goren_num, oran_csv, lot_num, disi_num])

# 1) Sheets IMPORTDATA icin dogrudan temiz CSV (BOM'suz, virgul ondalikli oran, tam sayi lot)
with open("sektorpazar.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f, quoting=csv.QUOTE_MINIMAL)
    writer.writerow(columns)
    for row in csv_rows:
        writer.writerow(row)

# 2) Excel ciktisi (korundu)
artifact = pd.DataFrame(excel_rows, columns=columns)
with pd.ExcelWriter("sektorpazar.xlsx", engine="openpyxl") as writer:
    artifact.to_excel(writer, index=False, sheet_name="SektorPazar")
    worksheet = writer.sheets["SektorPazar"]
    thousands_format = "#,##0"

    for row in range(2, len(artifact) + 2):
        for col in ("F", "H", "I"):
            if worksheet[f"{col}{row}"].value != "":
                worksheet[f"{col}{row}"].number_format = thousands_format

print("✅ sektorpazar.csv ve sektorpazar.xlsx başarıyla güncellendi.")
