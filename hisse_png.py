#!/usr/bin/env python3
from concurrent.futures import ProcessPoolExecutor
import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image

OUT = Path(os.environ.get("CHART_OUT_DIR", "hisse-charts"))
KINDS = (
    "fiyat_ema",
    "macd",
    "bollinger",
    "bollinger_100",
    "rsi",
    "diosc",
    "hacim",
    "hisse_vs_xu100",
    "hisse_vs_sektor",
)
DIRS = {k: OUT / f"{k}_png" for k in KINDS}
for d in DIRS.values():
    d.mkdir(parents=True, exist_ok=True)

MAX_BARS = 450
SEARCH_DIRS = (
    Path("."),
    Path("inputs"),
    Path("artifacts/hisse_fiyat"),
    Path("artifacts/indikator_getiri_ciktilari"),
)
IND_SHEETS = (
    "EMA_23", "EMA_50", "EMA_100",
    "MACD", "Sinyal", "Histogram",
    "BB_Ust", "BB_Orta", "BB_Alt",
    "RSI", "DIOSC", "Hacim 20", "Hacim 50",
)


def resolve(name: str, env_var: str | None = None) -> Path:
    if env_var:
        env_val = os.environ.get(env_var)
        if env_val:
            p = Path(env_val)
            if p.exists():
                return p
            raise FileNotFoundError(f"{env_var}={p}")

    for base in SEARCH_DIRS:
        p = base / name
        if p.exists():
            return p
    raise FileNotFoundError(f"'{name}' bulunamadı.")


def load_hisseler(csv_name: str = "dates.csv") -> list[str]:
    for base in (Path("data"), Path("."), Path("inputs")):
        p = base / csv_name
        if p.exists():
            df = pd.read_csv(p, encoding="utf-8")
            if df.shape[1] < 2:
                raise ValueError(f"'{p}' içinde B sütunu bulunamadı.")
            return list(dict.fromkeys(str(v).strip() for v in df.iloc[:, 1].dropna() if str(v).strip()))
    raise FileNotFoundError(f"'{csv_name}' bulunamadı.")


def num(s: pd.Series) -> pd.Series:
    if s.dtype == object:
        s = s.astype(str).str.strip().str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    return pd.to_numeric(s, errors="coerce")


def load_ltr(xls: pd.ExcelFile, sheet: str) -> pd.DataFrame | None:
    if sheet not in xls.sheet_names:
        return None
    df = pd.read_excel(xls, sheet_name=sheet, index_col=0)
    df.columns = df.columns.astype(str).str.strip()
    return df.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)


def save_png(fig, path: Path) -> None:
    fig.subplots_adjust(left=0, right=1, top=1, bottom=0)
    fig.savefig(path, dpi=100)
    plt.close(fig)
    with Image.open(path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(path, optimize=True)


def render(job: tuple[str, str, pd.DataFrame]) -> tuple[str, str]:
    kind, sym, df = job
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")
    x = range(len(df))

    if kind == "fiyat_ema":
        for c, col, lw in (
            ("#D32F2F", "EMA_100", 0.75),
            ("#2E7D32", "EMA_50", 0.75),
            ("#7B1FA2", "EMA_23", 0.70),
            ("#000000", "Kapanış", 1.25),
        ):
            ax.plot(x, df[col], color=c, lw=lw, alpha=0.85 if col != "Kapanış" else 1.0)
    elif kind == "macd":
        h = df["Histogram"].fillna(0)
        ax.bar(x, h, color=["#66BB6A" if v >= 0 else "#EF9A9A" for v in h], width=0.8, alpha=0.75, zorder=1)
        ax.axhline(0, color="#757575", lw=0.65, alpha=0.85, zorder=2)
        ax.plot(x, df["MACD"], color="#1565C0", lw=1.0, zorder=3)
        ax.plot(x, df["Sinyal"], color="#D32F2F", lw=0.9, zorder=4)
    elif kind in ("bollinger", "bollinger_100"):
        for c, col, lw in (
            ("#1565C0", "BB_Ust", 0.75),
            ("#1565C0", "BB_Alt", 0.75),
            ("#D32F2F", "BB_Orta", 0.75),
            ("#000000", "Kapanış", 1.25),
        ):
            ax.plot(x, df[col], color=c, lw=lw, alpha=0.85 if col != "Kapanış" else 1.0)
    elif kind == "rsi":
        ax.axhspan(30, 50, fc="#FCE4EC", alpha=0.95, zorder=1)
        ax.axhspan(50, 70, fc="#E8F5E9", alpha=0.95, zorder=1)
        for y, ls in ((30, "--"), (50, "-"), (70, "--")):
            ax.axhline(y, color="#9E9E9E", lw=0.5, ls=ls, alpha=0.75, zorder=2)
        ax.plot(x, df["RSI"], color="#7B1FA2", lw=1.15, zorder=3)
        ax.set_ylim(0, 100)
    elif kind == "diosc":
        v = df["DIOSC"].fillna(0)
        ax.bar(x, v, color=["#2E7D32" if i >= 0 else "#D32F2F" for i in v], width=0.8, alpha=0.85, zorder=1)
        ax.axhline(0, color="#757575", lw=0.75, alpha=0.9, zorder=2)
    elif kind == "hacim":
        ax.plot(x, df["Hacim50"], color="#D32F2F", lw=0.95, alpha=0.9)
        ax.plot(x, df["Hacim20"], color="#2E7D32", lw=1.05, alpha=0.95)
    elif kind in ("hisse_vs_xu100", "hisse_vs_sektor"):
        for y0, y1, fc in ((0, 25, "#FCE4EC"), (25, 50, "#E3F2FD"), (50, 75, "#FCE4EC"), (75, 100, "#E3F2FD")):
            ax.axhspan(y0, y1, fc=fc, alpha=0.95, zorder=1)
        for y, ls in ((25, "--"), (50, "-"), (75, "--")):
            ax.axhline(y, color="#757575", lw=0.5, ls=ls, alpha=0.7, zorder=2)
        ax.plot(x, df["deger"], color="#000000", lw=1.15, zorder=3)
        ax.set_ylim(0, 100)

    ax.axis("off")
    ax.margins(
        x=0.01,
        y=0.06 if kind in ("fiyat_ema", "bollinger", "bollinger_100", "hacim") else (0.0 if kind in ("rsi", "hisse_vs_xu100", "hisse_vs_sektor") else 0.08),
    )
    save_png(fig, DIRS[kind] / f"{sym}.png")
    return kind, sym


def main() -> None:
    hisseler = load_hisseler("dates.csv")
    fiyat_file = resolve("hisse_fiyat.xlsx", "HISSE_XLSX")
    ind_file = resolve("hisse_indikator.xlsx", "HISSE_INDIKATOR_XLSX")

    with pd.ExcelFile(fiyat_file) as xf:
        close_sheet = "Kapanış" if "Kapanış" in xf.sheet_names else xf.sheet_names[0]
        close = load_ltr(xf, close_sheet)
    if close is None:
        raise RuntimeError(f"'{fiyat_file}' içinde kapanış sayfası okunamadı.")

    with pd.ExcelFile(ind_file) as xi:
        ind = {s: load_ltr(xi, s) for s in IND_SHEETS}

    hxu = hsek = None
    try:
        kiyas_file = resolve("hisse_pazar_sektor_dolasim.xlsx", "KIYAS_XLSX")
        with pd.ExcelFile(kiyas_file) as xe:
            hxu = load_ltr(xe, "hisse vs xu100")
            hsek = load_ltr(xe, "hisse vs sektor")
    except FileNotFoundError:
        print("⚠️ 'hisse_pazar_sektor_dolasim.xlsx' bulunamadı; hisse vs xu100 / hisse vs sektor PNG'leri atlandı.")

    jobs: list[tuple[str, str, pd.DataFrame]] = []

    def pack(kind: str, sym: str, mapping: dict[str, pd.DataFrame | None], tail_bars: int | None = None) -> None:
        if any(df is None or sym not in df.columns for df in mapping.values()):
            return
        d = pd.DataFrame({out_col: num(df[sym]) for out_col, df in mapping.items()}).dropna(how="all").reset_index(drop=True)
        if tail_bars is not None:
            d = d.tail(tail_bars).reset_index(drop=True)
        if not d.empty:
            jobs.append((kind, sym, d))

    for sym in hisseler:
        pack("fiyat_ema", sym, {"Kapanış": close, "EMA_23": ind["EMA_23"], "EMA_50": ind["EMA_50"], "EMA_100": ind["EMA_100"]})
        pack("macd", sym, {"MACD": ind["MACD"], "Sinyal": ind["Sinyal"], "Histogram": ind["Histogram"]})
        pack("bollinger", sym, {"Kapanış": close, "BB_Ust": ind["BB_Ust"], "BB_Orta": ind["BB_Orta"], "BB_Alt": ind["BB_Alt"]})
        pack("bollinger_100", sym, {"Kapanış": close, "BB_Ust": ind["BB_Ust"], "BB_Orta": ind["BB_Orta"], "BB_Alt": ind["BB_Alt"]}, tail_bars=100)
        pack("rsi", sym, {"RSI": ind["RSI"]})
        pack("diosc", sym, {"DIOSC": ind["DIOSC"]})
        pack("hacim", sym, {"Hacim20": ind["Hacim 20"], "Hacim50": ind["Hacim 50"]})
        pack("hisse_vs_xu100", sym, {"deger": hxu})
        pack("hisse_vs_sektor", sym, {"deger": hsek})

    counts = {k: sum(kind == k for kind, _, _ in jobs) for k in KINDS}
    print(" | ".join(f"{k}: {v}" for k, v in counts.items()))
    if not jobs:
        raise RuntimeError("0 PNG görevi üretildi")

    with ProcessPoolExecutor() as pool:
        done = list(pool.map(render, jobs))

    for k in KINDS:
        n = sum(kind == k for kind, _ in done)
        if n:
            print(f"✅ {n} adet {k} PNG '{DIRS[k]}' klasörüne yazıldı.")


if __name__ == "__main__":
    main()
