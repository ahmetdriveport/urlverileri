#!/usr/bin/env python3
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image

BASE_OUT_DIR = Path("endeks-charts")
FIYAT_EMA_OUT_DIR = BASE_OUT_DIR / "fiyat_ema_png"
MACD_OUT_DIR = BASE_OUT_DIR / "macd_png"
BOLLINGER_OUT_DIR = BASE_OUT_DIR / "bollinger_png"
RSI_OUT_DIR = BASE_OUT_DIR / "rsi_png"
DIOSC_OUT_DIR = BASE_OUT_DIR / "diosc_png"
SEKTOR_VS_XU100_OUT_DIR = BASE_OUT_DIR / "sektor_vs_xu100_png"

for out_dir in [
    FIYAT_EMA_OUT_DIR,
    MACD_OUT_DIR,
    BOLLINGER_OUT_DIR,
    RSI_OUT_DIR,
    DIOSC_OUT_DIR,
    SEKTOR_VS_XU100_OUT_DIR,
]:
    out_dir.mkdir(parents=True, exist_ok=True)

PRICE_SHEET = "Kapanış"
EMA_SHEETS = ["EMA_23", "EMA_50", "EMA_100"]
MACD_SHEETS = ["MACD", "Sinyal", "Histogram"]
BB_SHEETS = ["BB_Ust", "BB_Orta", "BB_Alt"]
RSI_SHEET = "RSI"
DIOSC_SHEET = "DIOSC"
SEKTOR_VS_XU100_SHEET = "sektor vs XU100"
ENDEKS_KONUM_SHEET = "endeks konum 0-100"
MAX_BARS = 450


def resolve_input_file(filename: str, artifact_dir: str | None = None) -> Path:
    candidates = [
        Path(filename),
        Path("inputs") / filename,
    ]
    if artifact_dir:
        candidates.append(Path("downloaded_artifacts") / artifact_dir / filename)
        candidates.append(Path(artifact_dir) / filename)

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


def load_endeks_listesi(df_close: pd.DataFrame, df_konum: pd.DataFrame | None = None) -> list[str]:
    """Önce 'endeks konum 0-100' sayfasındaki Endeks Kodu listesini alır, yoksa Kapanış sütunlarını kullanır."""
    endeksler: list[str] = []
    seen: set[str] = set()

    if df_konum is not None and "Endeks Kodu" in df_konum.columns:
        for val in df_konum["Endeks Kodu"].dropna().tolist():
            sym = str(val).strip()
            if sym and sym not in seen:
                seen.add(sym)
                endeksler.append(sym)

    for col in df_close.columns:
        sym = str(col).strip()
        if sym and sym != "Tarih" and sym not in seen:
            seen.add(sym)
            endeksler.append(sym)

    return endeksler


def render_price_ema(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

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

    ax.bar(x, hist, color=bar_colors, width=0.8, alpha=0.75, zorder=1)
    ax.axhline(0, color="#757575", linewidth=0.65, alpha=0.85, zorder=2)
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

    ax.axhspan(30, 50, facecolor="#FCE4EC", alpha=0.95, zorder=1)
    ax.axhspan(50, 70, facecolor="#E8F5E9", alpha=0.95, zorder=1)

    ax.axhline(30, color="#E57373", linewidth=0.5, linestyle="--", alpha=0.7, zorder=2)
    ax.axhline(50, color="#9E9E9E", linewidth=0.55, alpha=0.75, zorder=2)
    ax.axhline(70, color="#81C784", linewidth=0.5, linestyle="--", alpha=0.7, zorder=2)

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

    ax.bar(x, vals, color=bar_colors, width=0.8, alpha=0.85, zorder=1)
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


def render_sektor_vs_xu100(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    values = df["deger"]

    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    ax.axhspan(0, 25, facecolor="#FCE4EC", alpha=0.95, zorder=1)
    ax.axhspan(25, 50, facecolor="#E3F2FD", alpha=0.95, zorder=1)
    ax.axhspan(50, 75, facecolor="#FCE4EC", alpha=0.95, zorder=1)
    ax.axhspan(75, 100, facecolor="#E3F2FD", alpha=0.95, zorder=1)

    ax.axhline(25, color="#9E9E9E", linewidth=0.45, linestyle="--", alpha=0.65, zorder=2)
    ax.axhline(50, color="#757575", linewidth=0.55, alpha=0.75, zorder=2)
    ax.axhline(75, color="#9E9E9E", linewidth=0.45, linestyle="--", alpha=0.65, zorder=2)

    x = range(len(values))
    ax.plot(x, values, color="#000000", linewidth=1.15, zorder=3)

    ax.set_ylim(0, 100)
    ax.axis("off")
    ax.margins(x=0.01, y=0)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = SEKTOR_VS_XU100_OUT_DIR / f"{symbol}.png"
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
    pd.DataFrame | None,
]:
    fiyat_file = resolve_input_file("main_indis_fiyat.xlsx", "main-indis-fiyat-results")
    ind_file = resolve_input_file("indis_indicators.xlsx", "indis-indicators-results")

    df_close = pd.read_excel(fiyat_file, sheet_name=PRICE_SHEET, index_col=0)
    df_close.columns = df_close.columns.astype(str).str.strip()
    df_close_ltr = df_close.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    df_konum: pd.DataFrame | None = None
    df_sxu_ltr: pd.DataFrame | None = None
    try:
        ek_file = resolve_input_file("endeks_kiyas.xlsx", "endeks-kiyas-results")
        with pd.ExcelFile(ek_file) as xls_ek:
            ek_sheets = set(xls_ek.sheet_names)
            if ENDEKS_KONUM_SHEET in ek_sheets:
                df_konum = pd.read_excel(xls_ek, sheet_name=ENDEKS_KONUM_SHEET)
            if SEKTOR_VS_XU100_SHEET in ek_sheets:
                df_sxu = pd.read_excel(xls_ek, sheet_name=SEKTOR_VS_XU100_SHEET, index_col=0)
                df_sxu.columns = df_sxu.columns.astype(str).str.strip()
                df_sxu_ltr = df_sxu.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)
    except FileNotFoundError:
        print("⚠️ 'endeks_kiyas.xlsx' bulunamadı; sektor vs XU100 PNG'leri ve konum verisi atlandı.")

    takip_endeksler = load_endeks_listesi(df_close_ltr, df_konum)

    with pd.ExcelFile(ind_file) as xls_ind:
        ind_sheets = set(xls_ind.sheet_names)

        def _load_sheet(name: str) -> pd.DataFrame | None:
            if name not in ind_sheets:
                return None
            df = pd.read_excel(xls_ind, sheet_name=name, index_col=0)
            df.columns = df.columns.astype(str).str.strip()
            return df.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

        ema_raw = {s: _load_sheet(s) for s in EMA_SHEETS}
        macd_raw = {s: _load_sheet(s) for s in MACD_SHEETS}
        bb_raw = {s: _load_sheet(s) for s in BB_SHEETS}
        rsi_df = _load_sheet(RSI_SHEET)
        diosc_df = _load_sheet(DIOSC_SHEET)

    ema_tasks: list[tuple[str, pd.DataFrame]] = []
    macd_tasks: list[tuple[str, pd.DataFrame]] = []
    bb_tasks: list[tuple[str, pd.DataFrame]] = []
    rsi_tasks: list[tuple[str, pd.DataFrame]] = []
    diosc_tasks: list[tuple[str, pd.DataFrame]] = []
    sektor_xu100_tasks: list[tuple[str, pd.DataFrame]] = []

    for sym in takip_endeksler:
        if sym in df_close_ltr.columns and all(
            ema_raw[s] is not None and sym in ema_raw[s].columns for s in EMA_SHEETS
        ):
            df_e = pd.DataFrame(
                {
                    "Kapanış": clean_num(df_close_ltr[sym]),
                    **{s: clean_num(ema_raw[s][sym]) for s in EMA_SHEETS},
                }
            ).dropna(how="all")
            if not df_e.empty:
                ema_tasks.append((sym, df_e))

        if all(macd_raw[s] is not None and sym in macd_raw[s].columns for s in MACD_SHEETS):
            df_m = pd.DataFrame({s: clean_num(macd_raw[s][sym]) for s in MACD_SHEETS}).dropna(
                how="all"
            )
            if not df_m.empty:
                macd_tasks.append((sym, df_m))

        if sym in df_close_ltr.columns and all(
            bb_raw[s] is not None and sym in bb_raw[s].columns for s in BB_SHEETS
        ):
            df_b = pd.DataFrame(
                {
                    "Kapanış": clean_num(df_close_ltr[sym]),
                    **{s: clean_num(bb_raw[s][sym]) for s in BB_SHEETS},
                }
            ).dropna(how="all")
            if not df_b.empty:
                bb_tasks.append((sym, df_b))

        if rsi_df is not None and sym in rsi_df.columns:
            df_r = pd.DataFrame({"RSI": clean_num(rsi_df[sym])}).dropna(how="all")
            if not df_r.empty:
                rsi_tasks.append((sym, df_r))

        if diosc_df is not None and sym in diosc_df.columns:
            df_d = pd.DataFrame({"DIOSC": clean_num(diosc_df[sym])}).dropna(how="all")
            if not df_d.empty:
                diosc_tasks.append((sym, df_d))

        if df_sxu_ltr is not None and sym in df_sxu_ltr.columns:
            df_s = pd.DataFrame({"deger": clean_num(df_sxu_ltr[sym])}).dropna(how="all")
            if not df_s.empty:
                sektor_xu100_tasks.append((sym, df_s))

    return ema_tasks, macd_tasks, bb_tasks, rsi_tasks, diosc_tasks, sektor_xu100_tasks, df_konum


def main() -> None:
    ema_tasks, macd_tasks, bb_tasks, rsi_tasks, diosc_tasks, sektor_xu100_tasks, _ = build_tasks()

    counts = {
        "ema": len(ema_tasks),
        "macd": len(macd_tasks),
        "bb": len(bb_tasks),
        "rsi": len(rsi_tasks),
        "diosc": len(diosc_tasks),
        "sektor_xu100": len(sektor_xu100_tasks),
    }
    print("png_indis görev sayıları:", counts)
    if sum(counts.values()) == 0:
        raise RuntimeError("0 PNG görevi üretildi; sayfa veya sütun adlarını kontrol et.")

    with ProcessPoolExecutor() as ex:
        if ema_tasks:
            list(ex.map(render_price_ema, ema_tasks))
        if macd_tasks:
            list(ex.map(render_macd, macd_tasks))
        if bb_tasks:
            list(ex.map(render_bollinger, bb_tasks))
        if rsi_tasks:
            list(ex.map(render_rsi, rsi_tasks))
        if diosc_tasks:
            list(ex.map(render_diosc, diosc_tasks))
        if sektor_xu100_tasks:
            list(ex.map(render_sektor_vs_xu100, sektor_xu100_tasks))


if __name__ == "__main__":
    main()
