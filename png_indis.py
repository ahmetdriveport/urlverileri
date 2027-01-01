#!/usr/bin/env python3
from concurrent.futures import ProcessPoolExecutor
import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image

OUT = Path(os.environ.get("ENDKS_CHART_OUT_DIR") or os.environ.get("CHART_OUT_DIR") or "endeks-charts")
DIRS = {k: OUT / f"{k}_png" for k in ("fiyat_ema", "macd", "bollinger", "rsi", "diosc", "sektor_vs_xu100")}
for d in DIRS.values():
    d.mkdir(parents=True, exist_ok=True)
MAX_BARS = 450

SEARCH_DIRS = (
    Path("."),
    Path("inputs"),
    Path("downloaded_artifacts"),
    Path("artifacts/endeks_fiyat"),
    Path("artifacts/indikator_getiri_ciktilari"),
)


def resolve(name: str, art: str, env_var: str | None = None) -> Path:
    if env_var:
        env_val = os.environ.get(env_var)
        if env_val:
            p = Path(env_val)
            if p.exists():
                return p
            raise FileNotFoundError(f"{env_var}={p}")

    candidates = [
        Path(name),
        Path("inputs") / name,
        Path("downloaded_artifacts") / art / name,
        Path(art) / name,
        *(d / name for d in SEARCH_DIRS),
    ]
    for p in candidates:
        if p.exists():
            return p
    raise FileNotFoundError(name)


def num(s: pd.Series) -> pd.Series:
    if s.dtype == object:
        s = s.astype(str).str.strip().str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    return pd.to_numeric(s, errors="coerce")


def save_png(fig, path: Path) -> None:
    fig.subplots_adjust(left=0, right=1, top=1, bottom=0)
    fig.savefig(path, dpi=100)
    plt.close(fig)
    with Image.open(path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(path, optimize=True)


def render(job: tuple[str, str, pd.DataFrame]) -> None:
    kind, sym, df = job
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#fff")
    ax.set_facecolor("#fff")
    x = range(len(df))
    if kind == "fiyat_ema":
        for c, col, lw in (
            ("#D32F2F", "EMA_100", 0.75),
            ("#2E7D32", "EMA_50", 0.75),
            ("#7B1FA2", "EMA_23", 0.7),
            ("#000", "Kapanış", 1.25),
        ):
            ax.plot(x, df[col], color=c, lw=lw, alpha=0.85 if col != "Kapanış" else 1)
    elif kind == "macd":
        h = df["Histogram"].fillna(0)
        ax.bar(x, h, color=["#66BB6A" if v >= 0 else "#EF9A9A" for v in h], width=0.8, alpha=0.75)
        ax.axhline(0, color="#757575", lw=0.65)
        ax.plot(x, df["MACD"], color="#1565C0", lw=1)
        ax.plot(x, df["Sinyal"], color="#D32F2F", lw=0.9)
    elif kind == "bollinger":
        for c, col, lw in (
            ("#1565C0", "BB_Ust", 0.75),
            ("#1565C0", "BB_Alt", 0.75),
            ("#D32F2F", "BB_Orta", 0.75),
            ("#000", "Kapanış", 1.25),
        ):
            ax.plot(x, df[col], color=c, lw=lw, alpha=0.85 if col != "Kapanış" else 1)
    elif kind == "rsi":
        ax.axhspan(30, 50, fc="#FCE4EC", alpha=0.95)
        ax.axhspan(50, 70, fc="#E8F5E9", alpha=0.95)
        for y, ls in ((30, "--"), (50, "-"), (70, "--")):
            ax.axhline(y, color="#9E9E9E", lw=0.5, ls=ls)
        ax.plot(x, df["RSI"], color="#7B1FA2", lw=1.15)
        ax.set_ylim(0, 100)
    elif kind == "diosc":
        v = df["DIOSC"].fillna(0)
        ax.bar(x, v, color=["#2E7D32" if i >= 0 else "#D32F2F" for i in v], width=0.8, alpha=0.85)
        ax.axhline(0, color="#757575", lw=0.75)
    elif kind == "sektor_vs_xu100":
        for y0, y1, fc in ((0, 25, "#FCE4EC"), (25, 50, "#E3F2FD"), (50, 75, "#FCE4EC"), (75, 100, "#E3F2FD")):
            ax.axhspan(y0, y1, fc=fc, alpha=0.95)
        for y, ls in ((25, "--"), (50, "-"), (75, "--")):
            ax.axhline(y, color="#757575", lw=0.5, ls=ls)
        ax.plot(x, df["deger"], color="#000", lw=1.15)
        ax.set_ylim(0, 100)
    ax.axis("off")
    ax.margins(
        x=0.01,
        y=0.06 if kind in ("fiyat_ema", "bollinger") else (0 if kind in ("rsi", "sektor_vs_xu100") else 0.08),
    )
    save_png(fig, DIRS[kind] / f"{sym}.png")


def load_ltr(xls: pd.ExcelFile, sheet: str) -> pd.DataFrame | None:
    if sheet not in xls.sheet_names:
        return None
    df = pd.read_excel(xls, sheet_name=sheet, index_col=0)
    df.columns = df.columns.astype(str).str.strip()
    return df.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)


def main() -> None:
    fiyat = resolve("endeks_fiyat.xlsx", "endeks_fiyat", "ENDEKS_XLSX")
    ind = resolve("endeks_indikator.xlsx", "indikator_getiri_ciktilari", "ENDEKS_INDIKATOR_XLSX")

    with pd.ExcelFile(fiyat) as xf:
        close_sheet = "Kapanış" if "Kapanış" in xf.sheet_names else xf.sheet_names[0]
        close = load_ltr(xf, close_sheet)
    if close is None:
        raise RuntimeError(f"{fiyat} içinde kapanış sayfası okunamadı.")

    with pd.ExcelFile(ind) as xi:
        sheets = {
            s: load_ltr(xi, s)
            for s in (
                "EMA_23", "EMA_50", "EMA_100",
                "MACD", "Sinyal", "Histogram",
                "BB_Ust", "BB_Orta", "BB_Alt",
                "RSI", "DIOSC",
            )
        }

    konum = sxu = None
    try:
        kiyas_path = resolve("hisse_pazar_sektor_dolasim.xlsx", "indikator_getiri_ciktilari", "KIYAS_XLSX")
        with pd.ExcelFile(kiyas_path) as xe:
            if "endeks konum 0-100" in xe.sheet_names:
                konum = pd.read_excel(xe, "endeks konum 0-100")
            sxu = load_ltr(xe, "sektor vs XU100")
    except FileNotFoundError:
        pass

    syms = []
    if konum is not None and "Endeks Kodu" in konum.columns:
        syms += [str(v).strip() for v in konum["Endeks Kodu"].dropna() if str(v).strip()]
    syms += [c for c in close.columns if c != "Tarih" and c not in syms]

    jobs = []
    for s in syms:
        def pack(kind, cols):
            if all(
                s in close.columns if k == "Kapanış" else (sheets.get(k) is not None and s in sheets[k].columns)
                for k in cols
            ):
                d = pd.DataFrame({k: num((close if k == "Kapanış" else sheets[k])[s]) for k in cols}).dropna(how="all")
                if not d.empty:
                    jobs.append((kind, s, d))

        pack("fiyat_ema", ("Kapanış", "EMA_23", "EMA_50", "EMA_100"))
        pack("macd", ("MACD", "Sinyal", "Histogram"))
        pack("bollinger", ("Kapanış", "BB_Ust", "BB_Orta", "BB_Alt"))
        pack("rsi", ("RSI",))
        pack("diosc", ("DIOSC",))
        if sxu is not None and s in sxu.columns:
            d = pd.DataFrame({"deger": num(sxu[s])}).dropna(how="all")
            if not d.empty:
                jobs.append(("sektor_vs_xu100", s, d))

    print(
        f"jobs={len(jobs)} | "
        f"fiyat_ema={sum(j[0]=='fiyat_ema' for j in jobs)}, "
        f"bollinger={sum(j[0]=='bollinger' for j in jobs)}"
    )
    if not jobs:
        raise RuntimeError("0 PNG görevi üretildi")
    with ProcessPoolExecutor() as ex:
        list(ex.map(render, jobs))


if __name__ == "__main__":
    main()
