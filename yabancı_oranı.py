#!/usr/bin/env python3
from concurrent.futures import ProcessPoolExecutor
import json
import logging
import os
from pathlib import Path
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image
import requests
from selenium import webdriver
from selenium.common.exceptions import TimeoutException
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager

secret = json.loads(os.environ["GAIJIN"])
AJAX_URL = secret["ajax_url"]
BASE_PAGE = secret["base_page"]
USER_AGENT = secret.get("user_agent", "Mozilla/5.0")

CHROMEDRIVER_PATH = os.getenv("CHROMEDRIVER_PATH", "")
HEADLESS = os.getenv("SELENIUM_HEADLESS", "true").lower() in ("1", "true", "yes")

BASE_DIR = Path(__file__).resolve().parent
DATES_FILE = BASE_DIR / "data" / "dates.csv"
CERT_PATH = BASE_DIR / "data" / "ti.crt"
PIVOT_FILE = Path("pivot_gaijin.xlsx")

BASE_OUT_DIR = Path("gaijin-charts")
GAIJIN_OUT_DIR = BASE_OUT_DIR / "gaijin_png"
GAIJIN_OUT_DIR.mkdir(parents=True, exist_ok=True)

MAX_ROWS = 500
MAX_BARS = 450

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def get_cookies_with_selenium(path: str, headless: bool, url: str) -> list[dict]:
    opts = Options()
    if headless:
        try:
            opts.add_argument("--headless=new")
        except Exception:
            opts.add_argument("--headless")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--disable-gpu")
    opts.add_argument(f"--user-agent={USER_AGENT}")

    service = Service(path) if path else Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=opts)
    driver.set_page_load_timeout(60)
    try:
        for attempt in range(5):
            try:
                driver.get(url)
                time.sleep(2)
                return driver.get_cookies()
            except TimeoutException:
                logger.warning(f"Timeout {attempt + 1}")
                time.sleep(2 * (attempt + 1))
            except Exception as e:
                logger.error(f"Selenium hata: {e}")
                time.sleep(2 * (attempt + 1))
        raise RuntimeError("Cookie alınamadı")
    finally:
        driver.quit()


def cookie_header_from_list(cookies: list[dict]) -> str:
    return ", ".join([f"{x['name']}={x['value']}" for x in cookies])


def safe_post(session, url, payload, headers, n=5, backoff=2.0):
    verify = str(CERT_PATH) if CERT_PATH.exists() else True
    for attempt in range(n):
        try:
            r = session.post(url, json=payload, headers=headers, timeout=30, verify=verify)
            if r.ok:
                return r
        except Exception as e:
            logger.error(f"POST hata: {e}, deneme {attempt + 1}/{n}")
            time.sleep(backoff * (attempt + 1))
    return None


def load_dates_and_hisseler(path: Path = DATES_FILE) -> tuple[list, list[str]]:
    df = pd.read_csv(path, encoding="utf-8")
    df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
    dates = df["Tarih"].dropna().sort_values(ascending=False).tolist()

    hisseler: list[str] = []
    seen: set[str] = set()
    for val in df.iloc[:, 1].dropna().tolist():
        sym = str(val).strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            hisseler.append(sym)
    return dates, hisseler


def fetch_for_target_range(session, start, end, endeks="09"):
    payload = {
        "baslangicTarih": start,
        "bitisTarihi": end,
        "sektor": None,
        "endeks": endeks,
        "hisse": None,
    }
    headers = {
        "Content-Type": "application/json; charset=UTF-8",
        "X-Requested-With": "XMLHttpRequest",
        "Origin": "https://isyatirim.com.tr",
        "Referer": BASE_PAGE,
        "User-Agent": USER_AGENT,
        "Cookie": session.headers.get("Cookie", ""),
    }
    r = safe_post(session, AJAX_URL, payload, headers)
    if r and r.ok:
        try:
            return r.json().get("d", [])
        except Exception:
            pass
    return []


def clean_num(series: pd.Series) -> pd.Series:
    if series.dtype == object:
        s = (
            series.astype(str)
            .str.strip()
            .str.replace(".", "", regex=False)
            .str.replace(",", ".", regex=False)
        )
        return pd.to_numeric(s, errors="coerce")
    return pd.to_numeric(series, errors="coerce")


def render_gaijin(task: tuple[str, pd.Series]) -> str:
    symbol, values = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # Sol (0) = en eski tarih, Sag (N-1) = en yeni tarih
    x = range(len(values))
    ax.plot(x, values, color="#1565C0", linewidth=1.15, zorder=3)

    ax.axis("off")
    ax.margins(x=0.01, y=0.06)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = GAIJIN_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def build_gaijin_tasks(
    pivot_df: pd.DataFrame, takip_hisseler: list[str]
) -> list[tuple[str, pd.Series]]:
    df_ltr = pivot_df.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)
    df_ltr.columns = df_ltr.columns.astype(str).str.strip().str.upper()

    tasks: list[tuple[str, pd.Series]] = []
    for sym in takip_hisseler:
        if sym not in df_ltr.columns:
            continue
        s = clean_num(df_ltr[sym]).dropna().reset_index(drop=True)
        if not s.empty:
            tasks.append((sym, s))
    return tasks


def main() -> None:
    dates, hisseler = load_dates_and_hisseler(DATES_FILE)
    session = requests.Session()
    cookies = get_cookies_with_selenium(CHROMEDRIVER_PATH, HEADLESS, BASE_PAGE)
    session.headers.update({"Cookie": cookie_header_from_list(cookies), "User-Agent": USER_AGENT})

    all_data = []
    cnt = 0
    for i, dt in enumerate(dates):
        end = dt.strftime("%d-%m-%Y")
        if i + 1 < len(dates):
            start = dates[i + 1].strftime("%d-%m-%Y")
            recs = fetch_for_target_range(session, start, end)
            if recs:
                for r in recs:
                    r["Tarih"] = end
                all_data += recs
                cnt += 1
        if cnt >= MAX_ROWS:
            break

    if not all_data:
        logger.warning("Veri yok")
        return

    df = pd.DataFrame(all_data)[["Tarih", "HISSE_KODU", "YAB_ORAN_END"]]
    df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
    df["HISSE_KODU"] = df["HISSE_KODU"].astype(str).str.strip().str.upper()
    df["YAB_ORAN_END"] = pd.to_numeric(df["YAB_ORAN_END"], errors="coerce").round(2)
    df = df[df["HISSE_KODU"].isin(hisseler)]

    dupes = df.duplicated(subset=["Tarih", "HISSE_KODU"], keep=False)
    dropped = df[dupes]
    if not dropped.empty:
        logger.warning(f"{len(dropped)} satir duplicate oldugu icin iptal edildi")
    df = df[~dupes]

    pivot_df = df.pivot(index="Tarih", columns="HISSE_KODU", values="YAB_ORAN_END")
    pivot_df = pivot_df.reindex(columns=hisseler).sort_index(axis=1)

    pivot_df = pivot_df.sort_index(ascending=True)
    pivot_df = pivot_df.ffill()
    pivot_df = pivot_df.sort_index(ascending=False)

    pivot_excel = pivot_df.copy()
    pivot_excel.index = pivot_excel.index.strftime("%d.%m.%Y")

    latest_dt = pivot_df.index[0]
    latest_str = latest_dt.strftime("%d.%m.%Y")
    latest_series = pd.to_numeric(pivot_df.loc[latest_dt], errors="coerce").round(2)
    latest_df = pd.DataFrame(
        {
            "Tarih": latest_str,
            "Hisse Kodu": latest_series.index,
            "Yabanci Oran%": latest_series.values,
        }
    ).reset_index(drop=True)

    with pd.ExcelWriter(PIVOT_FILE, engine="openpyxl") as writer:
        pivot_excel.to_excel(writer, sheet_name="Pivot")
        latest_df.to_excel(writer, sheet_name="Son_Tarih", index=False)

    logger.info(
        f"{pivot_excel.shape} boyutlu pivot ve {len(latest_df)} satirlik Son_Tarih sayfasi '{PIVOT_FILE}' dosyasina yazildi"
    )

    tasks = build_gaijin_tasks(pivot_df, hisseler)
    logger.info(f"Gaijin PNG gorev sayisi: {len(tasks)}")
    if tasks:
        with ProcessPoolExecutor() as pool:
            done = list(pool.map(render_gaijin, tasks))
        logger.info(f"{len(done)} adet Gaijin PNG '{GAIJIN_OUT_DIR}' klasorune yazildi.")


if __name__ == "__main__":
    main()
