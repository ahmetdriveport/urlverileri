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

FIYAT_EMA_OUT_DIR.mkdir(parents=True, exist_ok=True)
MACD_OUT_DIR.mkdir(parents=True, exist_ok=True)

PRICE_SHEET = "Kapanış"
EMA_SHEETS = ["EMA_23", "EMA_50", "EMA_100"]
MACD_SHEETS = ["MACD", "Sinyal", "Histogram"]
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


def build_tasks() -> tuple[list[tuple[str, pd.DataFrame]], list[tuple[str, pd.DataFrame]]]:
    fiyat_file = resolve_input_file("fiyat.xlsx")
    ind_file = resolve_input_file("indicators.xlsx")

    df_close = pd.read_excel(fiyat_file, sheet_name=PRICE_SHEET, index_col=0)
    df_close_ltr = df_close.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    ema_dfs_ltr: dict[str, pd.DataFrame] = {}
    macd_dfs_ltr: dict[str, pd.DataFrame] = {}

    with pd.ExcelFile(ind_file) as xls:
        available_sheets = set(xls.sheet_names)

        for sheet in EMA_SHEETS:
            if sheet in available_sheets:
                df_e = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                ema_dfs_ltr[sheet] = df_e.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        for sheet in MACD_SHEETS:
            if sheet in available_sheets:
                df_m = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                macd_dfs_ltr[sheet] = df_m.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    # Fiyat + EMA görevleri
    ema_symbols = [
        str(col).strip()
        for col in df_close_ltr.columns
        if all(sheet in ema_dfs_ltr and col in ema_dfs_ltr[sheet].columns for sheet in ema_dfs_ltr)
    ]

    ema_tasks: list[tuple[str, pd.DataFrame]] = []
    for sym in ema_symbols:
        data = {"Kapanış": clean_num(df_close_ltr[sym])}
        for sheet, df_e in ema_dfs_ltr.items():
            data[sheet] = clean_num(df_e[sym])

        df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
        if not df_sym.empty:
            ema_tasks.append((sym, df_sym))

    # MACD + Sinyal + Histogram görevleri
    macd_tasks: list[tuple[str, pd.DataFrame]] = []
    if all(s in macd_dfs_ltr for s in MACD_SHEETS):
        macd_symbols = [
            str(col).strip()
            for col in macd_dfs_ltr["MACD"].columns
            if col in macd_dfs_ltr["Sinyal"].columns and col in macd_dfs_ltr["Histogram"].columns
        ]

        for sym in macd_symbols:
            data = {
                "MACD": clean_num(macd_dfs_ltr["MACD"][sym]),
                "Sinyal": clean_num(macd_dfs_ltr["Sinyal"][sym]),
                "Histogram": clean_num(macd_dfs_ltr["Histogram"][sym]),
            }
            df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
            if not df_sym.empty:
                macd_tasks.append((sym, df_sym))

    return ema_tasks, macd_tasks


def main() -> None:
    ema_tasks, macd_tasks = build_tasks()
    print(f"Fiyat/EMA grafik sayısı: {len(ema_tasks)} | MACD grafik sayısı: {len(macd_tasks)}")

    if ema_tasks:
        with ProcessPoolExecutor() as pool:
            done_ema = list(pool.map(render_price_ema, ema_tasks))
        print(f"✅ {len(done_ema)} adet Fiyat/EMA PNG '{FIYAT_EMA_OUT_DIR}' klasörüne yazıldı.")

    if macd_tasks:
        with ProcessPoolExecutor() as pool:
            done_macd = list(pool.map(render_macd, macd_tasks))
        print(f"✅ {len(done_macd)} adet MACD PNG '{MACD_OUT_DIR}' klasörüne yazıldı.")


if __name__ == "__main__":
    main()
