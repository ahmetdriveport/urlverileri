#!/usr/bin/env python3
from concurrent.futures import ProcessPoolExecutor
import hashlib
import json
import logging
import os
from pathlib import Path
import tempfile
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

raw_secret = os.environ.get("YABANCI_ORANI")
if not raw_secret:
    raise KeyError("YABANCI_ORANI ortam değişkeni bulunamadı.")
secret = json.loads(raw_secret)
AJAX_URL = secret["ajax_url"]
BASE_PAGE = secret["base_page"]
USER_AGENT = secret.get("user_agent", "Mozilla/5.0")

CHROMEDRIVER_PATH = os.getenv("CHROMEDRIVER_PATH", "")
HEADLESS = os.getenv("SELENIUM_HEADLESS", "true").lower() in ("1", "true", "yes")

BASE_DIR = Path(__file__).resolve().parent
DATES_FILE = BASE_DIR / "data" / "dates.csv"
CERT_PATH = BASE_DIR / "data" / "ti.crt"
OUTPUT_FILE = Path(os.environ.get("OUT_XLSX", "yabanci_orani.xlsx"))
PREV_XLSX_ENV = os.environ.get("PREV_XLSX", "")
PREV_ARTIFACT_DIR = Path(os.environ.get("PREV_ARTIFACT_DIR", "prev_artifact"))

BASE_OUT_DIR = Path(os.environ.get("CHART_OUT_DIR", "yabanci_orani-charts"))
CHART_OUT_DIR = BASE_OUT_DIR / "yabanci_orani_png"
CHART_OUT_DIR.mkdir(parents=True, exist_ok=True)

MAX_ROWS = 500
MAX_BARS = 450

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def calc_hisse_hash(hisseler: list[str]) -> str:
    payload = "|".join(s.strip().upper() for s in hisseler)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def find_previous_xlsx() -> Path | None:
    candidates: list[Path] = []
    if PREV_XLSX_ENV:
        candidates.append(Path(PREV_XLSX_ENV))
    candidates.append(PREV_ARTIFACT_DIR / OUTPUT_FILE.name)
    if PREV_ARTIFACT_DIR.exists():
        exact = sorted(PREV_ARTIFACT_DIR.rglob(OUTPUT_FILE.name))
        candidates.extend(exact)
        candidates.extend(sorted(PREV_ARTIFACT_DIR.rglob("*.xlsx")))

    for p in candidates:
        if p.exists() and p.is_file():
            return p
    return None


def load_previous_state(path: Path) -> tuple[pd.DataFrame | None, str | None]:
    try:
        with pd.ExcelFile(path) as xls:
            if "Pivot" not in xls.sheet_names:
                return None, None
            pivot_raw = pd.read_excel(xls, sheet_name="Pivot", index_col=0)
            pivot_raw.index = pd.to_datetime(pivot_raw.index, dayfirst=True, errors="coerce")
            pivot_raw = pivot_raw[~pivot_raw.index.isna()].sort_index(ascending=False)
            pivot_raw.columns = [str(c).strip().upper() for c in pivot_raw.columns]

            prev_hash = None
            if "Meta" in xls.sheet_names:
                meta = pd.read_excel(xls, sheet_name="Meta")
                if "key" in meta.columns and "value" in meta.columns:
                    row = meta.loc[meta["key"] == "hisse_hash", "value"]
                    if not row.empty:
                        prev_hash = str(row.iloc[0]).strip()
            return pivot_raw, prev_hash
    except Exception as e:
        logger.warning(f"Önceki Excel okunamadı ({path}): {e}")
        return None, None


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
    dates = df["Tarih"].dropna().sort_values(ascending=False).drop_duplicates().tolist()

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


def fetch_pivot_for_dates(
    target_dates: list, all_dates: list, hisseler: list[str]
) -> pd.DataFrame:
    if not target_dates:
        return pd.DataFrame(columns=hisseler)

    session = requests.Session()
    cookies = get_cookies_with_selenium(CHROMEDRIVER_PATH, HEADLESS, BASE_PAGE)
    session.headers.update({"Cookie": cookie_header_from_list(cookies), "User-Agent": USER_AGENT})

    date_to_idx = {dt: idx for idx, dt in enumerate(all_dates)}
    all_data = []
    for dt in target_dates:
        idx = date_to_idx.get(dt)
        if idx is None or idx + 1 >= len(all_dates):
            continue
        end = dt.strftime("%d-%m-%Y")
        start = all_dates[idx + 1].strftime("%d-%m-%Y")
        recs = fetch_for_target_range(session, start, end)
        if recs:
            for r in recs:
                r["Tarih"] = end
            all_data.extend(recs)

    if not all_data:
        return pd.DataFrame(columns=hisseler)

    df = pd.DataFrame(all_data)[["Tarih", "HISSE_KODU", "YAB_ORAN_END"]]
    df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
    df["HISSE_KODU"] = df["HISSE_KODU"].astype(str).str.strip().str.upper()
    df["YAB_ORAN_END"] = pd.to_numeric(df["YAB_ORAN_END"], errors="coerce").round(2)
    df = df.dropna(subset=["Tarih"])
    df = df[df["HISSE_KODU"].isin(hisseler)]

    dupes = df.duplicated(subset=["Tarih", "HISSE_KODU"], keep=False)
    if dupes.any():
        logger.warning(f"{int(dupes.sum())} satir duplicate oldugu icin iptal edildi")
    df = df[~dupes]

    pivot_df = df.pivot(index="Tarih", columns="HISSE_KODU", values="YAB_ORAN_END")
    return pivot_df.reindex(columns=hisseler)


def atomic_write_xlsx(out_path: Path, sheets: dict[str, pd.DataFrame]) -> None:
    parent = out_path.resolve().parent
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="wb", dir=parent, prefix=".tmp_", suffix=".xlsx", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
            for name, df in sheets.items():
                is_pivot = name == "Pivot"
                df.to_excel(writer, sheet_name=name, index=is_pivot)
        os.replace(tmp_path, out_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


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


def render_yabanci_orani(task: tuple[str, pd.Series]) -> str:
    symbol, values = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    x = range(len(values))
    ax.plot(x, values, color="#1565C0", linewidth=1.15, zorder=3)

    ax.axis("off")
    ax.margins(x=0.01, y=0.06)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = CHART_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def build_yabanci_orani_tasks(pivot_df: pd.DataFrame, takip_hisseler: list[str]) -> list[tuple[str, pd.Series]]:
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
    current_hash = calc_hisse_hash(hisseler)

    prev_path = find_previous_xlsx()
    prev_pivot, prev_hash = load_previous_state(prev_path) if prev_path else (None, None)

    hisse_changed = prev_pivot is None or prev_hash != current_hash
    if hisse_changed:
        logger.info("Hisse listesi değişti veya önceki artifact yok; tüm veri sıfırdan çekilecek.")
        target_dates = dates[:MAX_ROWS]
        new_pivot = fetch_pivot_for_dates(target_dates, dates, hisseler)
        if new_pivot.empty:
            logger.warning("Veri yok")
            return
        pivot_df = new_pivot
    else:
        existing_dates = set(prev_pivot.index)
        missing_dates = [d for d in dates if d not in existing_dates]
        logger.info(f"Hisse listesi aynı. Önceki satır: {len(prev_pivot)}, yeni tarih: {len(missing_dates)}")

        base = prev_pivot.reindex(columns=hisseler)
        if missing_dates:
            delta_pivot = fetch_pivot_for_dates(missing_dates, dates, hisseler)
            if not delta_pivot.empty:
                delta = delta_pivot.reindex(columns=hisseler)
                pivot_df = delta.combine_first(base)
            else:
                pivot_df = base
        else:
            pivot_df = base

    pivot_df = pivot_df[~pivot_df.index.duplicated(keep="last")]
    pivot_df = pivot_df.sort_index(ascending=True).ffill().sort_index(ascending=False)
    pivot_df = pivot_df.iloc[:MAX_ROWS].sort_index(axis=1)
    if pivot_df.empty:
        logger.warning("Pivot tablosu boş, Excel yazımı atlandı.")
        return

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

    meta_df = pd.DataFrame(
        [
            {"key": "hisse_hash", "value": current_hash},
            {"key": "hisse_count", "value": str(len(hisseler))},
            {"key": "row_count", "value": str(len(pivot_excel))},
        ]
    )

    atomic_write_xlsx(
        OUTPUT_FILE,
        {
            "Pivot": pivot_excel,
            "Son_Tarih": latest_df,
            "Meta": meta_df,
        },
    )
    logger.info(f"{pivot_excel.shape} boyutlu pivot '{OUTPUT_FILE}' dosyasına yazıldı.")

    tasks = build_yabanci_orani_tasks(pivot_df, hisseler)
    logger.info(f"Yabancı oranı PNG görev sayısı: {len(tasks)}")
    if tasks:
        with ProcessPoolExecutor() as pool:
            done = list(pool.map(render_yabanci_orani, tasks))
        logger.info(f"{len(done)} adet PNG '{CHART_OUT_DIR}' klasörüne yazıldı.")


if __name__ == "__main__":
    main()
