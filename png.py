from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from PIL import Image

BASE_OUT_DIR = Path("hisse-charts")
FIYAT_EMA_OUT_DIR = BASE_OUT_DIR / "fiyat_ema_png"
MACD_OUT_DIR = BASE_OUT_DIR / "macd_png"
BOLLINGER_OUT_DIR = BASE_OUT_DIR / "bollinger_png"
RSI_OUT_DIR = BASE_OUT_DIR / "rsi_png"
DIOSC_OUT_DIR = BASE_OUT_DIR / "diosc_png"
HACIM_OUT_DIR = BASE_OUT_DIR / "hacim_png"
HISSE_VS_XU100_OUT_DIR = BASE_OUT_DIR / "hisse_vs_xu100_png"
HISSE_VS_SEKTOR_OUT_DIR = BASE_OUT_DIR / "hisse_vs_sektor_png"

for out_dir in [
    FIYAT_EMA_OUT_DIR,
    MACD_OUT_DIR,
    BOLLINGER_OUT_DIR,
    RSI_OUT_DIR,
    DIOSC_OUT_DIR,
    HACIM_OUT_DIR,
    HISSE_VS_XU100_OUT_DIR,
    HISSE_VS_SEKTOR_OUT_DIR,
]:
    out_dir.mkdir(parents=True, exist_ok=True)

PRICE_SHEET = "Kapanış"
EMA_SHEETS = ["EMA_23", "EMA_50", "EMA_100"]
MACD_SHEETS = ["MACD", "Sinyal", "Histogram"]
BB_SHEETS = ["BB_Ust", "BB_Orta", "BB_Alt"]
RSI_SHEET = "RSI"
DIOSC_SHEET = "DIOSC"
HACIM_SHEETS = ["Hacim20", "Hacim50"]
HISSE_VS_XU100_SHEET = "hisse vs xu100"
HISSE_VS_SEKTOR_SHEET = "hisse vs sektor"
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


def _render_four_band_chart(symbol: str, values: pd.Series, out_dir: Path) -> str:
    fig, ax = plt.subplots(figsize=(3.2, 1.3), dpi=100)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")

    # 4 seviye arka plan: 0-25 pembe, 25-50 mavi, 50-75 pembe, 75-100 mavi
    ax.axhspan(0, 25, facecolor="#FCE4EC", alpha=0.95, zorder=1)
    ax.axhspan(25, 50, facecolor="#E3F2FD", alpha=0.95, zorder=1)
    ax.axhspan(50, 75, facecolor="#FCE4EC", alpha=0.95, zorder=1)
    ax.axhspan(75, 100, facecolor="#E3F2FD", alpha=0.95, zorder=1)

    # 25, 50, 75 yatay ayırıcı çizgiler
    ax.axhline(25, color="#9E9E9E", linewidth=0.45, linestyle="--", alpha=0.65, zorder=2)
    ax.axhline(50, color="#757575", linewidth=0.55, alpha=0.75, zorder=2)
    ax.axhline(75, color="#9E9E9E", linewidth=0.45, linestyle="--", alpha=0.65, zorder=2)

    # Siyah veri çizgisi
    x = range(len(values))
    ax.plot(x, values, color="#000000", linewidth=1.15, zorder=3)

    ax.set_ylim(0, 100)
    ax.axis("off")
    ax.margins(x=0.01, y=0)
    plt.subplots_adjust(left=0, right=1, top=1, bottom=0)

    out_path = out_dir / f"{symbol}.png"
    fig.savefig(out_path, dpi=100)
    plt.close(fig)

    with Image.open(out_path) as im:
        im.convert("P", palette=Image.ADAPTIVE, colors=32).save(out_path, optimize=True)

    return symbol


def render_hisse_vs_xu100(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    return _render_four_band_chart(symbol, df["deger"], HISSE_VS_XU100_OUT_DIR)


def render_hisse_vs_sektor(task: tuple[str, pd.DataFrame]) -> str:
    symbol, df = task
    return _render_four_band_chart(symbol, df["deger"], HISSE_VS_SEKTOR_OUT_DIR)


def build_tasks() -> tuple[
    list[tuple[str, pd.DataFrame]],
    list[tuple[str, pd.DataFrame]],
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
            df_d.columns = df_d.columns.astype(str).str.strip()
            df_diosc_ltr = df_d.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)

    # Fiyat + EMA görevleri
    ema_tasks: list[tuple[str, pd.DataFrame]] = []
    for sym in takip_hisseler:
        if sym not in df_close_ltr.columns:
            continue
        if not all(sheet in ema_dfs_ltr and sym in ema_dfs_ltr[sheet].columns for sheet in EMA_SHEETS):
            continue

        data = {"Kapanış": clean_num(df_close_ltr[sym])}
        for sheet in EMA_SHEETS:
            data[sheet] = clean_num(ema_dfs_ltr[sheet][sym])

        df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
        if not df_sym.empty:
            ema_tasks.append((sym, df_sym))

    # MACD + Sinyal + Histogram görevleri
    macd_tasks: list[tuple[str, pd.DataFrame]] = []
    if all(s in macd_dfs_ltr for s in MACD_SHEETS):
        for sym in takip_hisseler:
            if not all(sym in macd_dfs_ltr[s].columns for s in MACD_SHEETS):
                continue

            data = {
                "MACD": clean_num(macd_dfs_ltr["MACD"][sym]),
                "Sinyal": clean_num(macd_dfs_ltr["Sinyal"][sym]),
                "Histogram": clean_num(macd_dfs_ltr["Histogram"][sym]),
            }
            df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
            if not df_sym.empty:
                macd_tasks.append((sym, df_sym))

    # Fiyat + Bollinger Bantları görevleri
    bb_tasks: list[tuple[str, pd.DataFrame]] = []
    if all(s in bb_dfs_ltr for s in BB_SHEETS):
        for sym in takip_hisseler:
            if sym not in df_close_ltr.columns:
                continue
            if not all(sym in bb_dfs_ltr[s].columns for s in BB_SHEETS):
                continue

            data = {"Kapanış": clean_num(df_close_ltr[sym])}
            for sheet in BB_SHEETS:
                data[sheet] = clean_num(bb_dfs_ltr[sheet][sym])

            df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
            if not df_sym.empty:
                bb_tasks.append((sym, df_sym))

    # RSI görevleri
    rsi_tasks: list[tuple[str, pd.DataFrame]] = []
    if df_rsi_ltr is not None:
        for sym in takip_hisseler:
            if sym not in df_rsi_ltr.columns:
                continue
            df_sym = pd.DataFrame({"RSI": clean_num(df_rsi_ltr[sym])}).dropna(how="all").reset_index(drop=True)
            if not df_sym.empty:
                rsi_tasks.append((sym, df_sym))

    # DIOSC görevleri
    diosc_tasks: list[tuple[str, pd.DataFrame]] = []
    if df_diosc_ltr is not None:
        for sym in takip_hisseler:
            if sym not in df_diosc_ltr.columns:
                continue
            df_sym = pd.DataFrame({"DIOSC": clean_num(df_diosc_ltr[sym])}).dropna(how="all").reset_index(drop=True)
            if not df_sym.empty:
                diosc_tasks.append((sym, df_sym))

    # Hacim20 + Hacim50 görevleri
    hacim_tasks: list[tuple[str, pd.DataFrame]] = []
    if all(s in hacim_dfs_ltr for s in HACIM_SHEETS):
        for sym in takip_hisseler:
            if not all(sym in hacim_dfs_ltr[s].columns for s in HACIM_SHEETS):
                continue

            data = {
                "Hacim20": clean_num(hacim_dfs_ltr["Hacim20"][sym]),
                "Hacim50": clean_num(hacim_dfs_ltr["Hacim50"][sym]),
            }
            df_sym = pd.DataFrame(data).dropna(how="all").reset_index(drop=True)
            if not df_sym.empty:
                hacim_tasks.append((sym, df_sym))

    # endeks_kiyas.xlsx görevleri (hisse vs xu100 & hisse vs sektor)
    hisse_xu100_tasks: list[tuple[str, pd.DataFrame]] = []
    hisse_sektor_tasks: list[tuple[str, pd.DataFrame]] = []
    try:
        ek_file = resolve_input_file("endeks_kiyas.xlsx")
        with pd.ExcelFile(ek_file) as xls_ek:
            ek_sheets = set(xls_ek.sheet_names)

            if HISSE_VS_XU100_SHEET in ek_sheets:
                df_hxu = pd.read_excel(xls_ek, sheet_name=HISSE_VS_XU100_SHEET, index_col=0)
                df_hxu.columns = df_hxu.columns.astype(str).str.strip()
                df_hxu_ltr = df_hxu.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)
                for sym in takip_hisseler:
                    if sym not in df_hxu_ltr.columns:
                        continue
                    df_sym = (
                        pd.DataFrame({"deger": clean_num(df_hxu_ltr[sym])})
                        .dropna(how="all")
                        .reset_index(drop=True)
                    )
                    if not df_sym.empty:
                        hisse_xu100_tasks.append((sym, df_sym))

            if HISSE_VS_SEKTOR_SHEET in ek_sheets:
                df_hsek = pd.read_excel(xls_ek, sheet_name=HISSE_VS_SEKTOR_SHEET, index_col=0)
                df_hsek.columns = df_hsek.columns.astype(str).str.strip()
                df_hsek_ltr = df_hsek.iloc[:MAX_BARS].iloc[::-1].reset_index(drop=True)
                for sym in takip_hisseler:
                    if sym not in df_hsek_ltr.columns:
                        continue
                    df_sym = (
                        pd.DataFrame({"deger": clean_num(df_hsek_ltr[sym])})
                        .dropna(how="all")
                        .reset_index(drop=True)
                    )
                    if not df_sym.empty:
                        hisse_sektor_tasks.append((sym, df_sym))
    except FileNotFoundError:
        print("⚠️ 'endeks_kiyas.xlsx' bulunamadı; hisse vs xu100 / hisse vs sektor PNG'leri atlandı.")

    return (
        ema_tasks,
        macd_tasks,
        bb_tasks,
        rsi_tasks,
        diosc_tasks,
        hacim_tasks,
        hisse_xu100_tasks,
        hisse_sektor_tasks,
    )


def main() -> None:
    (
        ema_tasks,
        macd_tasks,
        bb_tasks,
        rsi_tasks,
        diosc_tasks,
        hacim_tasks,
        hisse_xu100_tasks,
        hisse_sektor_tasks,
    ) = build_tasks()
    print(
        f"Fiyat/EMA: {len(ema_tasks)} | "
        f"MACD: {len(macd_tasks)} | "
        f"Bollinger: {len(bb_tasks)} | "
        f"RSI: {len(rsi_tasks)} | "
        f"DIOSC: {len(diosc_tasks)} | "
        f"Hacim: {len(hacim_tasks)} | "
        f"Hisse vs XU100: {len(hisse_xu100_tasks)} | "
        f"Hisse vs Sektör: {len(hisse_sektor_tasks)}"
    )

    if ema_tasks:
        with ProcessPoolExecutor() as pool:
            done_ema = list(pool.map(render_price_ema, ema_tasks))
        print(f"✅ {len(done_ema)} adet Fiyat/EMA PNG '{FIYAT_EMA_OUT_DIR}' klasörüne yazıldı.")

    if macd_tasks:
        with ProcessPoolExecutor() as pool:
            done_macd = list(pool.map(render_macd, macd_tasks))
        print(f"✅ {len(done_macd)} adet MACD PNG '{MACD_OUT_DIR}' klasörüne yazıldı.")

    if bb_tasks:
        with ProcessPoolExecutor() as pool:
            done_bb = list(pool.map(render_bollinger, bb_tasks))
        print(f"✅ {len(done_bb)} adet Bollinger PNG '{BOLLINGER_OUT_DIR}' klasörüne yazıldı.")

    if rsi_tasks:
        with ProcessPoolExecutor() as pool:
            done_rsi = list(pool.map(render_rsi, rsi_tasks))
        print(f"✅ {len(done_rsi)} adet RSI PNG '{RSI_OUT_DIR}' klasörüne yazıldı.")

    if diosc_tasks:
        with ProcessPoolExecutor() as pool:
            done_diosc = list(pool.map(render_diosc, diosc_tasks))
        print(f"✅ {len(done_diosc)} adet DIOSC PNG '{DIOSC_OUT_DIR}' klasörüne yazıldı.")

    if hacim_tasks:
        with ProcessPoolExecutor() as pool:
            done_hacim = list(pool.map(render_hacim, hacim_tasks))
        print(f"✅ {len(done_hacim)} adet Hacim PNG '{HACIM_OUT_DIR}' klasörüne yazıldı.")

    if hisse_xu100_tasks:
        with ProcessPoolExecutor() as pool:
            done_hxu = list(pool.map(render_hisse_vs_xu100, hisse_xu100_tasks))
        print(f"✅ {len(done_hxu)} adet Hisse vs XU100 PNG '{HISSE_VS_XU100_OUT_DIR}' klasörüne yazıldı.")

    if hisse_sektor_tasks:
        with ProcessPoolExecutor() as pool:
            done_hsek = list(pool.map(render_hisse_vs_sektor, hisse_sektor_tasks))
        print(f"✅ {len(done_hsek)} adet Hisse vs Sektör PNG '{HISSE_VS_SEKTOR_OUT_DIR}' klasörüne yazıldı.")


if __name__ == "__main__":
    main()
