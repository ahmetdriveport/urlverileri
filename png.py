from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image

OUT_DIR = Path("charts_png")
OUT_DIR.mkdir(parents=True, exist_ok=True)

PRICE_SHEET = "Kapanış"
EMA_SHEETS = ["EMA_8", "EMA_23", "EMA_50", "EMA_100"]
MAX_BARS = 500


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


def render_one(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # Sol (0) = en eski tarih, Sağ (N-1) = en yeni tarih
    x = range(len(df))
    ax.plot(x, df["EMA_100"], color="#D32F2F", linewidth=1.05, alpha=0.9)
    ax.plot(x, df["EMA_50"], color="#2E7D32", linewidth=1.05, alpha=0.9)
    ax.plot(x, df["EMA_23"], color="#7B1FA2", linewidth=0.9, alpha=0.85)
    ax.plot(x, df["EMA_8"], color="#F57C00", linewidth=0.9, alpha=0.85)
    ax.plot(x, df["Kapanış"], color="#111111", linewidth=1.35)

    ax.axis("off")
    ax.margins(x=0.01, y=0.06)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = OUT_DIR / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def build_tasks() -> list[tuple[str, pd.DataFrame]]:
    fiyat_file = resolve_input_file("fiyat.xlsx")
    ind_file = resolve_input_file("indicators.xlsx")

    df_close = pd.read_excel(fiyat_file, sheet_name=PRICE_SHEET, index_col=0)
    df_close_ltr = df_close.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    ema_dfs_ltr: dict[str, pd.DataFrame] = {}
    with pd.ExcelFile(ind_file) as xls:
        available_sheets = set(xls.sheet_names)
        for sheet in EMA_SHEETS:
            if sheet in available_sheets:
                df_e = pd.read_excel(xls, sheet_name=sheet, index_col=0)
                ema_dfs_ltr[sheet] = df_e.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    common_symbols = [
        str(col).strip()
        for col in df_close_ltr.columns
        if all(sheet in ema_dfs_ltr and col in ema_dfs_ltr[sheet].columns for sheet in ema_dfs_ltr)
    ]

    tasks: list[tuple[str, pd.DataFrame]] = []
    for sym in common_symbols:
        data = {"Kapanış": clean_num(df_close_ltr[sym])}
        for sheet, df_e in ema_dfs_ltr.items():
            data[sheet] = clean_num(df_e[sym])

        df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
        if df_sym.empty:
            continue
        tasks.append((sym, df_sym))

    return tasks


def main() -> None:
    tasks = build_tasks()
    print(f"Grafik üretilecek hisse sayısı: {len(tasks)}")
    if not tasks:
        print("⚠️ Üretilecek grafik bulunamadı.")
        return

    with ProcessPoolExecutor() as pool:
        done = list(pool.map(render_one, tasks))

    print(f"✅ {len(done)} adet PNG '{OUT_DIR}' klasörüne yazıldı.")


if __name__ == "__main__":
    main()
