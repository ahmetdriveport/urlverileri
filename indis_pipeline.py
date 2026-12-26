import io
import os
import tempfile
import zipfile
import numpy as np
import pandas as pd
import requests
import yaml
from openpyxl.utils import get_column_letter
from tarih_ayar import secili_tarihleri_bul

ZIP_URL = "https://www.borsaistanbul.com/datum/PayEndeksleri.zip"
DATES_CSV = "data/dates.csv"
INDICATORS_YAML = "data/indicators.yaml"
CSV_MAP = {
    "Kapanış": "data/endeks_kapanış.csv",
    "Yüksek": "data/endeks_yüksek.csv",
    "Düşük": "data/endeks_düşük.csv",
}
OUT_FIYAT_XLSX = "main_indis_fiyat.xlsx"
OUT_IND_XLSX = "indis_indicators.xlsx"
OUT_PROFIT_XLSX = "indis_profit.xlsx"
MAX_SATIR = 500


def temizle_sayi(s):
    if s is None or pd.isna(s):
        return None
    if isinstance(s, (int, float, np.number)):
        return float(s)
    txt = str(s).strip()
    if not txt or txt.lower() in {"nan", "none"}:
        return None
    if "," in txt and "." in txt:
        if txt.rfind(",") > txt.rfind("."):
            txt = txt.replace(".", "").replace(",", ".")
        else:
            txt = txt.replace(",", "")
    elif "," in txt:
        txt = txt.replace(",", ".")
    elif txt.count(".") > 1:
        txt = txt.replace(".", "")
    elif "." in txt and len(txt.split(".")[-1]) > 2:
        txt = txt.replace(".", "")
    try:
        return float(txt)
    except Exception:
        return None


def parse_sayi(val):
    res = temizle_sayi(val)
    return np.nan if res is None else res


def clean_numeric_series(s):
    if s is None:
        return pd.Series(dtype=float)
    return s.apply(temizle_sayi)


# --- 1. FİYAT / ZIP / CSV ---

def takip_endekslerini_yukle(dates_csv: str = DATES_CSV) -> list[str]:
    df_csv = pd.read_csv(dates_csv, encoding="utf-8", dtype=str)
    if df_csv.shape[1] < 3:
        raise ValueError(f"{dates_csv} içinde 3. sütun bulunamadı.")
    kodlar = [
        str(x).strip().upper()
        for x in df_csv.iloc[:, 2].dropna().tolist()
        if str(x).strip()
    ]
    if not kodlar:
        raise ValueError(f"{dates_csv} 3. sütunundan endeks kodu alınamadı.")
    return sorted(set(kodlar))


def referans_tarihleri_yukle(dates_csv: str = DATES_CSV) -> list[str]:
    df_csv = pd.read_csv(dates_csv, encoding="utf-8", dtype=str)
    secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
    tarih_dt_sorted = sorted(
        set(pd.to_datetime(secili, dayfirst=True, errors="coerce").dropna().normalize())
    )
    if not tarih_dt_sorted:
        raise ValueError("dates.csv içinden geçerli referans tarih seçilemedi.")
    return [d.strftime("%d.%m.%Y") for d in reversed(tarih_dt_sorted)]


def csv_ham_oku(csv_path: str) -> pd.DataFrame:
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"CSV bulunamadı: {csv_path}")

    df = pd.read_csv(csv_path, encoding="utf-8", dtype=str)
    if df.empty:
        raise ValueError(f"CSV boş: {csv_path}")

    tarih_col = "Tarih" if "Tarih" in df.columns else df.columns[0]
    raw_dates = [str(x).strip() for x in df[tarih_col].fillna("").tolist()]
    parsed = pd.to_datetime(raw_dates, format="%d.%m.%Y", errors="coerce")
    if parsed.isna().any():
        bozuk = [d for d, p in zip(raw_dates, parsed) if pd.isna(p)]
        raise ValueError(f"{csv_path} içinde bozuk tarih var: {bozuk[:5]}")

    norm_dates = [p.strftime("%d.%m.%Y") for p in parsed]
    if len(set(norm_dates)) != len(norm_dates):
        raise ValueError(f"{csv_path} içinde mükerrer tarih var.")

    df = df.copy()
    df[tarih_col] = norm_dates
    df = df.set_index(tarih_col)
    df.index.name = "Tarih"
    df.columns = [str(c).strip().upper() for c in df.columns]
    return df


def sirala_ve_kirp_500_desc(df: pd.DataFrame) -> pd.DataFrame:
    dt = pd.to_datetime(df.index, format="%d.%m.%Y")
    sirali = df.assign(_dt=dt).sort_values("_dt", ascending=False).drop(columns=["_dt"])
    sirali = sirali.iloc[:MAX_SATIR].copy()
    sirali.index.name = "Tarih"
    return sirali


def pay_endeksleri_zip_oku(
    takip_kodlari: list[str],
    url: str = ZIP_URL,
) -> tuple[str, dict[str, dict[str, float]]]:
    resp = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=20)
    resp.raise_for_status()

    hedef_set = {k.strip().upper() for k in takip_kodlari}

    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        hedef_ad = next(
            (n for n in zf.namelist() if n.lower().endswith("fiyatendeksleri_priceindices.csv")),
            None,
        )
        if not hedef_ad:
            raise ValueError("ZIP içinde FiyatEndeksleri_PriceIndices.csv bulunamadı.")

        raw = zf.read(hedef_ad)
        for enc in ("utf-8-sig", "cp1254", "latin1"):
            try:
                metin = raw.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        else:
            raise ValueError("FiyatEndeksleri_PriceIndices.csv decode edilemedi.")

        sep = ";" if metin.count(";") > metin.count(",") else ","
        df = pd.read_csv(io.StringIO(metin), sep=sep, dtype=str)
        if df.empty:
            raise ValueError("FiyatEndeksleri_PriceIndices.csv boş.")

        ilk_kod = str(df.iloc[0, 1]).strip().upper() if df.shape[1] > 1 else ""
        if ilk_kod in {"INDEX CODE", "ENDEKS KODU"}:
            df = df.iloc[1:].copy()

        cols = {c.strip().upper(): c for c in df.columns}
        c_kod = next((v for k, v in cols.items() if "ENDEKS KODU" in k or "INDEX CODE" in k), df.columns[1])
        c_kur = next((v for k, v in cols.items() if "KUR TURU" in k or "CURRENCY" in k), None)
        c_tar = next((v for k, v in cols.items() if "TARIH" in k or "TARİH" in k or "DATE" in k), None)
        c_kap = next((v for k, v in cols.items() if "KAPANIS" in k or "KAPANIŞ" in k or "CLOSING" in k), None)
        c_dus = next((v for k, v in cols.items() if "EN DUSUK" in k or "EN DÜŞÜK" in k or "LOWEST" in k), None)
        c_yuk = next((v for k, v in cols.items() if "EN YUKSEK" in k or "EN YÜKSEK" in k or "HIGHEST" in k), None)

        if not c_tar or not c_kap or not c_kur:
            raise ValueError("ZIP CSV içinde TARIH, KAPANIS veya KUR TURU kolonu eksik.")

        df = df[df[c_kur].astype(str).str.strip().str.upper() == "TRY"].copy()

        tarih_dt = pd.to_datetime(df[c_tar].astype(str).str.strip(), dayfirst=True, errors="coerce")
        df = df[tarih_dt.notna()].copy()
        if df.empty:
            raise ValueError("ZIP içinde TRY satırlarında geçerli tarih bulunamadı.")

        tarih_dt = tarih_dt.loc[df.index]
        zip_tarih = tarih_dt.max().strftime("%d.%m.%Y")
        df["_dt_str"] = tarih_dt.dt.strftime("%d.%m.%Y")

        df_gun = df[df["_dt_str"] == zip_tarih]

        kayit: dict[str, dict[str, float]] = {}
        for _, row in df_gun.iterrows():
            kod = str(row.get(c_kod, "")).strip().upper()
            if kod not in hedef_set:
                continue
            kap = temizle_sayi(row.get(c_kap))
            dus = temizle_sayi(row.get(c_dus)) if c_dus else kap
            yuk = temizle_sayi(row.get(c_yuk)) if c_yuk else kap
            kayit[kod] = {"Kapanış": kap, "Düşük": dus, "Yüksek": yuk}

        if not kayit:
            raise ValueError(f"ZIP ({zip_tarih}) TRY satırlarında takip endekslerinden eşleşme yok.")

        return zip_tarih, kayit


def aday_csv_hazirla_bellekte(sayfa, df_csv, zip_tarih, zip_kayit):
    dt_zip = pd.to_datetime(zip_tarih, format="%d.%m.%Y")
    dt_csv_max = pd.to_datetime(df_csv.index, format="%d.%m.%Y").max()

    if dt_zip == dt_csv_max:
        print(f"[CSV/ZIP] {sayfa}: eşit ({zip_tarih}), ZIP eklenmedi.")
        return sirala_ve_kirp_500_desc(df_csv), False

    if dt_zip < dt_csv_max:
        print(
            f"[UYARI] {sayfa}: ZIP ({zip_tarih}) CSV'den eski "
            f"({dt_csv_max.strftime('%d.%m.%Y')}), eklenmedi."
        )
        return sirala_ve_kirp_500_desc(df_csv), False

    yeni_satir = {col: "" for col in df_csv.columns}
    for col in df_csv.columns:
        val = zip_kayit.get(col, {}).get(sayfa)
        if val is not None:
            yeni_satir[col] = repr(float(val))

    df_yeni = pd.DataFrame([yeni_satir], index=[zip_tarih])
    df_yeni.index.name = "Tarih"

    df_aday = sirala_ve_kirp_500_desc(pd.concat([df_yeni, df_csv], axis=0))
    print(f"[ADAY] {sayfa}: {zip_tarih} (TRY) bellekte eklendi.")
    return df_aday, True


def dogrula_ve_ffill_bellekte(sayfa, df_aday, ref_tarihler_desc):
    csv_set = set(df_aday.index)
    ref_set = set(ref_tarihler_desc)

    eksik = sorted(ref_set - csv_set, key=lambda x: pd.to_datetime(x, format="%d.%m.%Y"))
    fazla = sorted(csv_set - ref_set, key=lambda x: pd.to_datetime(x, format="%d.%m.%Y"))
    if eksik or fazla:
        raise ValueError(
            f"{sayfa} aday tarihleri referans ile birebir uyuşmuyor! "
            f"Eksik ({len(eksik)}): {eksik[:5]} | Fazla ({len(fazla)}): {fazla[:5]}"
        )

    if list(df_aday.index) != ref_tarihler_desc:
        raise ValueError(f"{sayfa} aday tarih sırası referans ile birebir aynı değil.")

    df_num = df_aday.reindex(index=ref_tarihler_desc).sort_index(axis=1)
    for col in df_num.columns:
        df_num[col] = df_num[col].map(temizle_sayi)

    df_ffill = df_num.iloc[::-1].ffill().iloc[::-1]
    if len(df_ffill) >= 2 and df_ffill.iloc[0].equals(df_ffill.iloc[1]):
        print(f"[UYARI] {sayfa}: son iki gün tüm endekslerde birebir aynı.")
    return df_ffill


def csv_atomik_kaydet(csv_path: str, df: pd.DataFrame):
    hedef_klasor = os.path.dirname(os.path.abspath(csv_path))
    os.makedirs(hedef_klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=hedef_klasor,
        prefix=".tmp_", suffix=".csv", delete=False,
    ) as tmp:
        tmp_path = tmp.name
        df.to_csv(tmp, index=True, lineterminator="\n")
    os.replace(tmp_path, csv_path)


def xlsx_atomik_kaydet(out_xlsx: str, tablolar: dict[str, pd.DataFrame]):
    hedef_klasor = os.path.dirname(os.path.abspath(out_xlsx))
    os.makedirs(hedef_klasor, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="wb", dir=hedef_klasor, prefix=".tmp_", suffix=".xlsx", delete=False,
    ) as tmp:
        tmp_path = tmp.name
    try:
        with pd.ExcelWriter(tmp_path, engine="openpyxl", mode="w") as writer:
            for sayfa, df in tablolar.items():
                df_out = df.copy()
                df_out.index.name = "Tarih"
                df_out.to_excel(writer, sheet_name=sayfa)
        os.replace(tmp_path, out_xlsx)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def fiyat_guncelle() -> tuple[list[str], dict[str, pd.DataFrame]]:
    takip_kodlari = takip_endekslerini_yukle(DATES_CSV)
    ref_tarihler_desc = referans_tarihleri_yukle(DATES_CSV)
    zip_tarih, zip_kayit = pay_endeksleri_zip_oku(takip_kodlari, ZIP_URL)
    print(f"[ZIP] TRY Tarih: {zip_tarih} | Referans son tarih: {ref_tarihler_desc[0]}")

    aday_csvler, degisen_sayfalar, tablolar = {}, {}, {}
    for sayfa, yol in CSV_MAP.items():
        df_ham = csv_ham_oku(yol)
        df_aday, degisti = aday_csv_hazirla_bellekte(sayfa, df_ham, zip_tarih, zip_kayit)
        tablolar[sayfa] = dogrula_ve_ffill_bellekte(sayfa, df_aday, ref_tarihler_desc)
        aday_csvler[sayfa] = (yol, df_aday)
        degisen_sayfalar[sayfa] = degisti

    ilk_sayfa = next(iter(tablolar))
    baz_idx = tablolar[ilk_sayfa].index
    for sayfa, df in tablolar.items():
        if not df.index.equals(baz_idx):
            raise ValueError(f"Sayfa tarihleri uyuşmuyor: {ilk_sayfa} != {sayfa}")

    for sayfa, (yol, df_aday) in aday_csvler.items():
        if degisen_sayfalar[sayfa]:
            csv_atomik_kaydet(yol, df_aday)
            print(f"[CSV] Güncellendi: {yol}")

    xlsx_atomik_kaydet(OUT_FIYAT_XLSX, tablolar)
    print(f"✅ {OUT_FIYAT_XLSX} güncellendi | Satır: {len(ref_tarihler_desc)}")
    return takip_kodlari, tablolar


# --- 2. İNDİKATÖRLER ---

def align_to_master(df, master_dates, tarih_kolon="Tarih"):
    if tarih_kolon in df.columns:
        df[tarih_kolon] = pd.to_datetime(df[tarih_kolon], dayfirst=True, errors="coerce")
        df = df.dropna(subset=[tarih_kolon]).set_index(tarih_kolon)
    master_sorted = pd.to_datetime(master_dates, dayfirst=True, errors="coerce").sort_values(ascending=True)
    df.index = pd.to_datetime(df.index, dayfirst=True, errors="coerce")
    df = df.reindex(master_sorted)
    for col in df.columns:
        ser = df[col]
        first_valid = ser.first_valid_index()
        if first_valid is not None:
            ser.loc[ser.index < first_valid] = pd.NA
            df[col] = ser
    return df


def normalize(x):
    if pd.isna(x):
        return None
    try:
        return round(float(x), 2)
    except Exception:
        return None


def ema_with_sma_start(series, length):
    s = pd.to_numeric(series, errors="coerce")
    if s.notna().sum() < length:
        return pd.Series(index=s.index, dtype=float)
    ema = pd.Series(index=s.index, dtype=float)
    valid = s.dropna()
    sma_start = valid.iloc[:length].mean()
    ema.loc[valid.index[length - 1]] = sma_start
    alpha = 2 / (length + 1)
    prev = sma_start
    for idx in valid.index[length:]:
        prev = alpha * valid.loc[idx] + (1 - alpha) * prev
        ema.loc[idx] = prev
    return ema


def calculate_rsi(series, period=14):
    s = pd.to_numeric(series, errors="coerce")
    d = s.diff()
    g = d.clip(lower=0)
    l = -d.clip(upper=0)
    ag = g.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    al = l.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    return 100 - (100 / (1 + (ag / al)))


def calculate_macd(series, fast=12, slow=26, signal=9):
    s = pd.to_numeric(series, errors="coerce")
    f = ema_with_sma_start(s, fast)
    sl = ema_with_sma_start(s, slow)
    m = f - sl
    sig = m.ewm(span=signal, adjust=False, min_periods=signal).mean()
    return pd.DataFrame({"MACD": m, "SIGNAL": sig, "HIST": m - sig})


def calculate_bb(series, length=20, mult=2):
    s = pd.to_numeric(series, errors="coerce")
    ma = s.rolling(window=length, min_periods=length).mean()
    std = s.rolling(window=length, min_periods=length).std(ddof=0)
    return pd.DataFrame({"UPPER": ma + mult * std, "MIDDLE": ma, "LOWER": ma - mult * std})


def rma(series, length):
    return series.ewm(alpha=1 / length, adjust=False, min_periods=length).mean()


def calculate_diosc(h, l, c, length=14):
    h = pd.to_numeric(h, errors="coerce")
    l = pd.to_numeric(l, errors="coerce")
    c = pd.to_numeric(c, errors="coerce")
    up = h.diff()
    down = -l.diff()
    plus = np.where((up > down) & (up > 0), up, 0.0)
    minus = np.where((down > up) & (down > 0), down, 0.0)
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    trr = rma(tr, length)
    p = 100 * rma(pd.Series(plus, index=h.index), length) / trr
    m = 100 * rma(pd.Series(minus, index=h.index), length) / trr
    return p - m


def hesapla_indikatorler(df, tanimlar):
    sonuc = {}
    for t in tanimlar:
        k = t["kind"]
        p = t.get("params", {}) or {}
        o = t["output"]
        try:
            if k == "ema":
                sonuc[o] = ema_with_sma_start(df["close"], p.get("length", 20)).apply(normalize)
            elif k == "rsi":
                sonuc[o] = calculate_rsi(df["close"], p.get("length", 14)).apply(normalize)
            elif k == "macd":
                c = calculate_macd(df["close"], fast=p.get("fast", 12), slow=p.get("slow", 26), signal=p.get("signal", 9))
                if isinstance(o, dict):
                    for src, dst in o.items():
                        sonuc[dst] = c[src].apply(normalize)
            elif k == "bollinger":
                bb = calculate_bb(df["close"], length=p.get("length", 20), mult=p.get("mult", 2))
                if isinstance(o, dict):
                    for src, dst in o.items():
                        if src in bb.columns:
                            sonuc[dst] = bb[src].apply(normalize)
                elif isinstance(o, str) and o:
                    sonuc[o] = bb["MIDDLE"].apply(normalize)
            elif k == "diosc":
                sonuc[o] = calculate_diosc(df["high"], df["low"], df["close"], p.get("length", 14)).apply(normalize)
        except Exception:
            bos = pd.Series(index=df.index, dtype=float).apply(normalize)
            if isinstance(o, dict):
                for dst in o.values():
                    sonuc[dst] = bos
            else:
                sonuc[o] = bos
    return sonuc


def indikator_hesapla(takip: list[str], tablolar: dict[str, pd.DataFrame]):
    with open(INDICATORS_YAML, "r", encoding="utf-8") as f:
        ayarlar = yaml.safe_load(f)["indikatorler"]

    dfc = tablolar["Kapanış"].copy()
    dfh = tablolar["Yüksek"].copy()
    dfl = tablolar["Düşük"].copy()

    dfc.index = pd.to_datetime(dfc.index, dayfirst=True, errors="raise")
    dfh.index = pd.to_datetime(dfh.index, dayfirst=True, errors="raise")
    dfl.index = pd.to_datetime(dfl.index, dayfirst=True, errors="raise")

    master = dfc.index.sort_values(ascending=True)
    sayfa_df = {}

    for h in sorted(set(takip)):
        try:
            dfs = pd.DataFrame(
                {
                    "close": clean_numeric_series(dfc.get(h)),
                    "high": clean_numeric_series(dfh.get(h)),
                    "low": clean_numeric_series(dfl.get(h)),
                },
                index=master,
            ).sort_index(ascending=True)
            sonuc = hesapla_indikatorler(dfs, ayarlar)
            for sa, ser in sonuc.items():
                al = align_to_master(ser.to_frame(h), master)
                sayfa_df.setdefault(sa, {})[h] = al[h]
        except Exception as e_item:
            print(f"⚠️ {h} indikatör hesaplanamadı: {e_item}")

    with pd.ExcelWriter(OUT_IND_XLSX, engine="openpyxl", mode="w") as w:
        for sa, sd in sayfa_df.items():
            df_out = pd.concat(sd.values(), axis=1)
            df_out.columns = list(sd.keys())
            df_out.index.name = "Tarih"
            df_out = df_out.sort_index(ascending=False)
            df_out.index = pd.to_datetime(df_out.index, dayfirst=True, errors="coerce").strftime("%d.%m.%Y")
            df_out.to_excel(w, sheet_name=sa)

    print(f"✅ {OUT_IND_XLSX} oluşturuldu")


# --- 3. DEĞİŞİMLER / GETİRİ ---

def find_nearest_open(series, target_date):
    valid = series.index[series.index <= target_date]
    return valid.max() if len(valid) > 0 else None


def safe_div(a, b):
    if a is None or b is None or pd.isna(a) or pd.isna(b) or b == 0:
        return np.nan
    return (a / b - 1) * 100


def compute_returns(df, col, today, today_str):
    s = df.set_index("Tarih")[col].sort_index()
    if s.index.has_duplicates:
        s = s[~s.index.duplicated(keep="last")]

    if today not in s.index or pd.isna(s.loc[today]):
        return [today_str, col] + [np.nan] * 9

    fiyat_today = float(s.loc[today])
    pos = s.index.get_loc(today)
    if isinstance(pos, slice):
        pos = pos.stop - 1

    daily = safe_div(fiyat_today, s.iloc[pos - 1]) if pos > 0 else np.nan

    returns = {}
    for label, offset in [
        ("weekly", pd.DateOffset(weeks=1)),
        ("monthly", pd.DateOffset(months=1)),
        ("semi", pd.DateOffset(months=6)),
        ("yearly", pd.DateOffset(years=1)),
    ]:
        dt = find_nearest_open(s, today - offset)
        returns[label] = safe_div(fiyat_today, s.loc[dt]) if dt is not None else np.nan

    year_start = today - pd.DateOffset(years=1)
    sub = s.loc[(s.index >= year_start) & (s.index <= today)].dropna()
    if sub.empty:
        year_low = year_high = max_gain_loss = np.nan
    else:
        year_low = float(sub.min())
        year_high = float(sub.max())
        low_date = sub.idxmin()
        high_date = sub.idxmax()
        if year_low == 0 or year_high == 0:
            max_gain_loss = np.nan
        else:
            max_gain_loss = (
                (year_high / year_low - 1) * 100
                if low_date < high_date
                else (year_low / year_high - 1) * 100
            )

    return [
        today_str, col, fiyat_today, daily,
        returns["weekly"], returns["monthly"], returns["semi"], returns["yearly"],
        year_low, year_high, max_gain_loss,
    ]


def getiri_hesapla():
    df = pd.read_excel(OUT_FIYAT_XLSX, sheet_name="Kapanış")
    if "Tarih" not in df.columns:
        df = df.rename(columns={df.columns[0]: "Tarih"})

    for col in df.columns:
        if col != "Tarih":
            df[col] = df[col].map(parse_sayi)

    df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
    df = df.dropna(subset=["Tarih"]).sort_values("Tarih")
    if df.empty:
        raise ValueError(f"{OUT_FIYAT_XLSX} içinde geçerli tarih satırı bulunamadı.")

    today = df["Tarih"].max()
    today_str = today.strftime("%d.%m.%Y")

    columns = [
        "Tarih", "Hisse Kodu", "Fiyat", "Günlük%", "Haftalık%", "Aylık%",
        "6 Aylık%", "Yıllık%", "Yıl Düşük", "Yıl Yüksek", "Max Kar/Zarar",
    ]
    results = {
        col: compute_returns(df, col, today, today_str)
        for col in df.columns
        if col != "Tarih"
    }
    returns_table = pd.DataFrame.from_dict(results, orient="index", columns=columns)
    for c in columns[2:]:
        returns_table[c] = pd.to_numeric(returns_table[c], errors="coerce").round(2)
    returns_table.reset_index(drop=True, inplace=True)

    with pd.ExcelWriter(OUT_PROFIT_XLSX, engine="openpyxl") as writer:
        returns_table.to_excel(writer, index=False, sheet_name="Sheet1")
        ws = writer.sheets["Sheet1"]
        for idx, col in enumerate(columns, start=1):
            letter = get_column_letter(idx)
            if col in {"Fiyat", "Yıl Düşük", "Yıl Yüksek"}:
                fmt = "#,##0.00"
            elif col in columns[3:]:
                fmt = "0.00"
            else:
                fmt = None
            if fmt:
                for row_idx in range(2, len(returns_table) + 2):
                    cell = ws.cell(row=row_idx, column=idx)
                    if cell.value is not None:
                        cell.number_format = fmt
            ws.column_dimensions[letter].width = max(len(col) + 4, 14)

    print(f"✅ {OUT_PROFIT_XLSX} yazıldı")


def main():
    try:
        takip, tablolar = fiyat_guncelle()
        indikator_hesapla(takip, tablolar)
        getiri_hesapla()
    except Exception as e:
        print(f"❌ Endeks pipeline başarısız: {e}")
        raise


if __name__ == "__main__":
    main()
