from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image

BASE_OUT_DIR = Path("charts_450")
FIYAT_EMA_OUT_DIR = BASE_OUT_DIR / "fiyat_ema_png"
MACD_OUT_DIR = BASE_OUT_DIR / "macd_png"
BOLLINGER_OUT_DIR = BASE_OUT_DIR / "bollinger_png"
RSI_OUT_DIR = BASE_OUT_DIR / "rsi_png"
DIOSC_OUT_DIR = BASE_OUT_DIR / "diosc_png"
HACIM_OUT_DIR = BASE_OUT_DIR / "hacim_png"

FIYAT_EMA_OUT_DIR.mkdir(parents=True, exist_ok=True)
MACD_OUT_DIR.mkdir(parents=True, exist_ok=True)
BOLLINGER_OUT_DIR.mkdir(parents=True, exist_ok=True)
RSI_OUT_DIR.mkdir(parents=True, exist_ok=True)
DIOSC_OUT_DIR.mkdir(parents=True, exist_ok=True)
HACIM_OUT_DIR.mkdir(parents=True, exist_ok=True)

PRICE_SHEET = "Kapanış"
EMA_SHEETS = ["EMA_23", "EMA_50", "EMA_100"]
MACD_SHEETS = ["MACD", "Sinyal", "Histogram"]
BB_SHEETS = ["BB_Ust", "BB_Orta", "BB_Alt"]
RSI_SHEET = "RSI"
DIOSC_SHEET = "DIOSC"
HACIM_SHEETS = ["Hacim20", "Hacim50"]
MAX_BARS = 450


def resolve_input_file(filename: str) -> Path:
    candidates = [
        Path(filename),
        Path("inputs") / filename,
    ]
    for p in candidates:
        if p.exists():
            return p
    raise FileNotFoundError(f"'{filename}' bulunamadı. Kontrol edilen yollar: {candidates}")


def load_hisse_listesi(csv_filename: str = "dates.csv") -> list[str]:
    candidates = [
        Path("data") / csv_filename,
        Path(csv_filename),
        Path("inputs") / csv_filename,
    ]
    csv_path = next((p for p in candidates if p.exists()), None)
    if csv_path is None:
        raise FileNotFoundError(f"'{csv_filename}' bulunamadı. Kontrol edilen yollar: {candidates}")

    df_csv = pd.read_csv(csv_path, encoding="utf-8")
    if df_csv.shape[1] < 2:
        raise ValueError(f"'{csv_path}' içinde B sütunu bulunamadı.")

    hisseler: list[str] = []
    seen: set[str] = set()
    for val in df_csv.iloc[:, 1].dropna().tolist():
        sym = str(val).strip()
        if sym and sym not in seen:
            seen.add(sym)
            hisseler.append(sym)
    return hisseler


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


def render_price_ema(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # Sol (0) = en eski tarih, Sağ (N-1) = en yeni tarih
    x = range(len(df))
    ax.plot(x, df["EMA_100"], color="#D32F2F", linewidth=0.75, alpha=0.85)
    ax.plot(x, df["EMA_50"], color="#2E7D32", linewidth=0.75, alpha=0.85)
    ax.plot(x, df["EMA_23"], color="#7B1FA2", linewidth=0.70, alpha=0.85)
    ax.plot(x, df["Kapanış"], color="#000000", linewidth=1.25)

    ax.axis("off")
    ax.margins(x=0.01, y=0.06)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = FIYAT_EMA_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def render_macd(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    x = range(len(df))
    hist = df["Histogram"].fillna(0)
    bar_colors = ["#66BB6A" if v >= 0 else "#EF9A9A" for v in hist]

    # Histogram: sıfır çizgisine dayalı bar grafik
    ax.bar(x, hist, color=bar_colors, width=0.8, alpha=0.75, zorder=1)

    # Sıfır referans çizgisi
    ax.axhline(0, color="#757575", linewidth=0.65, alpha=0.85, zorder=2)

    # MACD (Mavi) ve Sinyal (Kırmızı) çizgi grafik
    ax.plot(x, df["MACD"], color="#1565C0", linewidth=1.0, zorder=3)
    ax.plot(x, df["Sinyal"], color="#D32F2F", linewidth=0.9, zorder=4)

    ax.axis("off")
    ax.margins(x=0.01, y=0.08)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = MACD_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def render_bollinger(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # Sol (0) = en eski tarih, Sağ (N-1) = en yeni tarih
    x = range(len(df))
    ax.plot(x, df["BB_Ust"], color="#1565C0", linewidth=0.75, alpha=0.85)
    ax.plot(x, df["BB_Alt"], color="#1565C0", linewidth=0.75, alpha=0.85)
    ax.plot(x, df["BB_Orta"], color="#D32F2F", linewidth=0.75, alpha=0.85)
    ax.plot(x, df["Kapanış"], color="#000000", linewidth=1.25)

    ax.axis("off")
    ax.margins(x=0.01, y=0.06)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = BOLLINGER_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def render_rsi(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # 30-50 arası açık pembe, 50-70 arası açık yeşil arka plan bantları
    ax.axhspan(30, 50, facecolor="#FCE4EC", alpha=0.95, zorder=1)
    ax.axhspan(50, 70, facecolor="#E8F5E9", alpha=0.95, zorder=1)

    # 30, 50, 70 yatay referans çizgileri
    ax.axhline(30, color="#E57373", linewidth=0.5, linestyle="--", alpha=0.7, zorder=2)
    ax.axhline(50, color="#9E9E9E", linewidth=0.55, alpha=0.75, zorder=2)
    ax.axhline(70, color="#81C784", linewidth=0.5, linestyle="--", alpha=0.7, zorder=2)

    # Mor RSI çizgisi
    x = range(len(df))
    ax.plot(x, df["RSI"], color="#7B1FA2", linewidth=1.15, zorder=3)

    ax.set_ylim(0, 100)
    ax.axis("off")
    ax.margins(x=0.01, y=0)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = RSI_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def render_diosc(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    x = range(len(df))
    vals = df["DIOSC"].fillna(0)
    bar_colors = ["#2E7D32" if v >= 0 else "#D32F2F" for v in vals]

    # Sıfırdan büyükler yeşil, küçükler kırmızı bar
    ax.bar(x, vals, color=bar_colors, width=0.8, alpha=0.85, zorder=1)

    # Sıfır referans çizgisi
    ax.axhline(0, color="#757575", linewidth=0.75, alpha=0.9, zorder=2)

    ax.axis("off")
    ax.margins(x=0.01, y=0.08)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = DIOSC_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def render_hacim(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # Sol (0) = en eski tarih, Sağ (N-1) = en yeni tarih
    x = range(len(df))
    ax.plot(x, df["Hacim50"], color="#D32F2F", linewidth=0.95, alpha=0.9)
    ax.plot(x, df["Hacim20"], color="#2E7D32", linewidth=1.05, alpha=0.95)

    ax.axis("off")
    ax.margins(x=0.01, y=0.06)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = HACIM_OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def build_tasks() -> tuple[
    list[tuple[str, pd.DataFrame]],
    list[tuple[str, pd.DataFrame]],
    list[tuple[str, pd.DataFrame]],
    list[tuple[str, pd.DataFrame]],
    list[tuple[str, pd.DataFrame]],
    list[tuple[str, pd.DataFrame]],
]:
    takip_hisseler = load_hisse_listesi("dates.csv")
    fiyat_file = resolve_input_file("fiyat.xlsx")
    ind_file = resolve_input_file("indicators.xlsx")

    df_close = pd.read_excel(fiyat_file, sheet_name=PRICE_SHEET, index_col=0)
    df_close.columns = df_close.columns.astype(str).str.strip()
    df_close_ltr = df_close.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    ema_dfs_ltr: dict[str, pd.DataFrame] = {}
    macd_dfs_ltr: dict[str, pd.DataFrame] = {}
    bb_dfs_ltr: dict[str, pd.DataFrame] = {}
    hacim_dfs_ltr: dict[str, pd.DataFrame] = {}
    df_rsi_ltr: pd.DataFrame | None = None
    df_diosc_ltr: pd.DataFrame | None = None

    with pd.ExcelFile(ind_file) as xls:
        available_sheets = set(xls.sheet_names)

        for sheet in EMA_SHEETS:
            if sheet in available_sheets:
                df_e = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                df_e.columns = df_e.columns.astype(str).str.strip()
                ema_dfs_ltr[sheet] = df_e.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        for sheet in MACD_SHEETS:
            if sheet in available_sheets:
                df_m = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                df_m.columns = df_m.columns.astype(str).str.strip()
                macd_dfs_ltr[sheet] = df_m.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        for sheet in BB_SHEETS:
            if sheet in available_sheets:
                df_b = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                df_b.columns = df_b.columns.astype(str).str.strip()
                bb_dfs_ltr[sheet] = df_b.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        for sheet in HACIM_SHEETS:
            if sheet in available_sheets:
                df_h = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                df_h.columns = df_h.columns.astype(str).str.strip()
                hacim_dfs_ltr[sheet] = df_h.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        if RSI_SHEET in available_sheets:
            df_r = pd.read_excel(xls, sheet_name=RSI_SHEET, index_col=0)
            df_r.columns = df_r.columns.astype(str).str.strip()
            df_rsi_ltr = df_r.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        if DIOSC_SHEET in available_sheets:
            df_d = pd.read_excel(xls, sheet_name=DIOSC_SHEET, index_col=0)
