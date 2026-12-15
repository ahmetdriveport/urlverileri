import json
import os
from collections import defaultdict
from bs4 import BeautifulSoup
import pandas as pd
import requests
from tarih_ayar import secili_tarihleri_bul


def temizle_sayi(s):
    s = str(s).strip()
    if not s:
        return None
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".")
    elif "." in s and len(s.split(".")[-1]) > 2:
        s = s.replace(".", "")
    try:
        return float(s)
    except Exception:
        return None


BASE_URL = json.loads(os.environ["MAININDIS"])["DATA_SOURCE_URL"]


def kapanis_tek_gun(g, a, y):
    try:
        r = requests.get(
            f"{BASE_URL}&gun={g}&ay={a}&yil={y}",
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        r.raise_for_status()
    except Exception:
        return []

    t = BeautifulSoup(r.text, "html.parser").find("table")
    if not t:
        return []

    trs = t.find_all("tr")
    if not trs:
        return []

    headers = [h.get_text(strip=True) for h in trs[0].find_all(["th", "td"])]
    ts = f"{g:02d}.{a:02d}.{y}"
    rows = []

    for tr in trs[1:]:
        c = [td.get_text(strip=True) for td in tr.find_all("td")]
        if len(c) != len(headers):
            continue
        r_map = dict(zip(headers, c))
        rows.append({
            "Tarih": ts,
            "Endeks": r_map.get("Menkul Adı") or r_map.get("Endeks"),
            "Kapanış": temizle_sayi(r_map.get("Son")),
            "Yüksek": temizle_sayi(r_map.get("Yüksek")),
            "Düşük": temizle_sayi(r_map.get("Düşük")),
        })
    return rows


try:
    df_csv = pd.read_csv("data/dates.csv", encoding="utf-8")
    secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
    takip = df_csv.iloc[:, 2].dropna().unique().tolist()

    tarih_index = pd.DatetimeIndex(pd.to_datetime(secili, dayfirst=True)).unique()
    takip_kolonlar = sorted(set(takip))

    tum = [v for t in secili for v in kapanis_tek_gun(*map(int, t.split(".")))]

    vg = defaultdict(list)
    for v in tum:
        vg[v["Tarih"]].append(v)

    ilk = {}
    for v in tum:
        ilk.setdefault(v["Endeks"], pd.to_datetime(v["Tarih"], dayfirst=True))

    endeksler = sorted({v["Endeks"] for v in tum})
    onceki = {}
    final = []

    for t in secili:
        td = pd.to_datetime(t, dayfirst=True)
        gv = {v["Endeks"]: v for v in vg.get(t, [])}
        sat = []
        for e in endeksler:
            if e in gv:
                sat.append(gv[e])
            elif e in onceki and td >= ilk[e]:
                k = onceki[e].copy()
                k["Tarih"] = t
                sat.append(k)
        onceki.update(gv)
        final.extend(sat)

    df = pd.DataFrame(final)

    def pivotla(df, kolon):
        if df.empty:
            return pd.DataFrame(
                index=tarih_index,
                columns=takip_kolonlar,
                dtype=float,
            ).sort_index(ascending=False).sort_index(axis=1)

        d = df.copy()
        d["Tarih"] = pd.to_datetime(d["Tarih"], dayfirst=True, errors="coerce")
        d = d[d["Tarih"].isin(tarih_index)].dropna(subset=["Tarih", "Endeks", kolon])
        d[kolon] = d[kolon].apply(temizle_sayi)

        p = d.pivot_table(index="Tarih", columns="Endeks", values=kolon, aggfunc="first")
        p = p.reindex(index=tarih_index, columns=takip_kolonlar).ffill()
        return p.sort_index(ascending=False).sort_index(axis=1)

    tablolar = {
        kolon: pivotla(df, kolon)
        for kolon in ["Kapanış", "Yüksek", "Düşük"]
    }

    with pd.ExcelWriter("main_indis_fiyat.xlsx", engine="openpyxl") as w:
        for sayfa_adi, tablo in tablolar.items():
            p_out = tablo.copy()
            p_out.index = pd.to_datetime(p_out.index).strftime("%d.%m.%Y")
            p_out.index.name = "Tarih"
            p_out.to_excel(w, sheet_name=sayfa_adi)

    print("✅ main_indis_fiyat.xlsx oluşturuldu")
except Exception as e:
    print("❌ main_indis_fiyat.xlsx oluşturulamadı:", e)
