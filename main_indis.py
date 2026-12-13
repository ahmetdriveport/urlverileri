import json
import os
import traceback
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
print(f"[LOG] BASE_URL yüklendi: {BASE_URL}")


def kapanis_tek_gun(g, a, y):
    url = f"{BASE_URL}&gun={g}&ay={a}&yil={y}"
    ts = f"{g:02d}.{a:02d}.{y}"
    try:
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        print(f"[LOG] {ts} -> HTTP {r.status_code}, boyut: {len(r.text)} bayt")
        r.raise_for_status()
    except Exception as e:
        print(f"[LOG] {ts} -> istek hatası: {type(e).__name__}: {e}")
        return []

    soup = BeautifulSoup(r.text, "html.parser")
    t = soup.find("table")
    if not t:
        print(f"[LOG] {ts} -> HTML içinde <table> bulunamadı")
        return []

    trs = t.find_all("tr")
    print(f"[LOG] {ts} -> toplam <tr> sayısı: {len(trs)}")
    if not trs:
        return []

    headers = [h.get_text(strip=True) for h in trs[0].find_all(["th", "td"])]
    print(f"[LOG] {ts} -> başlıklar: {headers}")

    rows = []
    atlanan = 0
    for idx, tr in enumerate(trs[1:], start=2):
        c = [td.get_text(strip=True) for td in tr.find_all("td")]
        if len(c) != len(headers):
            atlanan += 1
            print(f"[LOG] {ts} satır {idx} atlandı -> hücre sayısı {len(c)} != başlık {len(headers)}: {c}")
            continue
        r_map = dict(zip(headers, c))
        endeks_val = r_map.get("Menkul Adı") or r_map.get("Endeks")
        son_val = r_map.get("Son")
        yuksek_val = r_map.get("Yüksek")
        dusuk_val = r_map.get("Düşük")
        rows.append({
            "Tarih": ts,
            "Endeks": endeks_val,
            "Kapanış": temizle_sayi(son_val),
            "Yüksek": temizle_sayi(yuksek_val),
            "Düşük": temizle_sayi(dusuk_val),
        })

    print(f"[LOG] {ts} -> üretilen satır: {len(rows)}, atlanan satır: {atlanan}")
    if rows:
        print(f"[LOG] {ts} -> ilk kayıt örneği: {rows[0]}")
    return rows


try:
    print("[LOG] data/dates.csv okunuyor...")
    df_csv = pd.read_csv("data/dates.csv", encoding="utf-8")
    print(f"[LOG] dates.csv boyutu: {df_csv.shape}, sütunlar: {list(df_csv.columns)}")

    secili = secili_tarihleri_bul(df_csv["Tarih"].dropna().tolist())
    print(f"[LOG] secili tarih sayısı: {len(secili)} -> ilk 3: {secili[:3]}, son 3: {secili[-3:]}")

    takip = df_csv.iloc[:, 2].dropna().unique().tolist()
    print(f"[LOG] takip edilen endeks sayısı: {len(takip)} -> {takip}")

    tum = []
    for t in secili:
        parcalar = t.split(".")
        print(f"[LOG] tarih işleniyor: '{t}' -> parçalar: {parcalar}")
        g, a, y = map(int, parcalar)
        gun_satirlari = kapanis_tek_gun(g, a, y)
        tum.extend(gun_satirlari)

    print(f"[LOG] toplam ham kayıt ('tum'): {len(tum)}")

    vg = defaultdict(list)
    for v in tum:
        vg[v["Tarih"]].append(v)
    print(f"[LOG] vg tarih anahtarları: {list(vg.keys())}")

    ilk = {}
    for v in tum:
        ilk.setdefault(v["Endeks"], pd.to_datetime(v["Tarih"], dayfirst=True))
    print(f"[LOG] ilk kayıt sözlüğü anahtarları: {list(ilk.keys())}")

    raw_endeksler = {v["Endeks"] for v in tum}
    print(f"[LOG] raw_endeksler tipleri: {[(x, type(x).__name__) for x in raw_endeksler]}")
    endeksler = sorted(raw_endeksler)
    print(f"[LOG] sıralı endeksler ({len(endeksler)}): {endeksler}")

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
        print(f"[LOG] tarih {t} -> final'a eklenen satır: {len(sat)} (toplam final: {len(final)})")

    df = pd.DataFrame(final)
    print(f"[LOG] final DataFrame boyutu: {df.shape}, sütunlar: {list(df.columns)}")

    def pivotla(df, kolon, takip, tarih, haftalik=False):
        print(f"[LOG] pivotla başlıyor -> kolon={kolon}, haftalik={haftalik}, df.empty={df.empty}")
        df["Tarih"] = pd.to_datetime(df["Tarih"], dayfirst=True, errors="coerce")
        df = df[df["Tarih"].isin(pd.to_datetime(tarih, dayfirst=True))].dropna(subset=["Tarih", "Endeks", kolon])
        df[kolon] = df[kolon].apply(temizle_sayi)
        print(f"[LOG] pivotla filtre sonrası satır: {len(df)}")
        if haftalik:
            df["Hafta"] = df["Tarih"].dt.to_period("W")
            df["Gun"] = df["Tarih"].dt.dayofweek
            tercih = [4, 3, 2, 1, 0]
            haftalik_list = []
            for h, g in df.groupby("Hafta"):
                for gun in tercih:
                    s = g[g["Gun"] == gun]
                    if not s.empty:
                        haftalik_list.append(s)
                        break
            if not haftalik_list:
                print(f"[LOG] pivotla ({kolon}, haftalik=True) -> boş döndü")
                return pd.DataFrame()
            df = pd.concat(haftalik_list)
        p = df.pivot_table(index="Tarih", columns="Endeks", values=kolon, aggfunc="first").ffill()
        secilen_kolonlar = [e for e in p.columns if e in takip]
        print(f"[LOG] pivotla ({kolon}) -> p.shape={p.shape}, eşleşen takip kolonu={len(secilen_kolonlar)}")
        return p[secilen_kolonlar].sort_index(ascending=False).sort_index(axis=1)

    kapanis = pivotla(df.copy(), "Kapanış", takip, secili)
    yuksek = pivotla(df.copy(), "Yüksek", takip, secili)
    dusuk = pivotla(df.copy(), "Düşük", takip, secili)
    haftalik = pivotla(df.copy(), "Kapanış", takip, secili, haftalik=True)

    with pd.ExcelWriter("main_indis_fiyat.xlsx", engine="openpyxl") as w:
        for n, t in {"Kapanis": kapanis, "Yuksek": yuksek, "Dusuk": dusuk}.items():
            t.index = t.index.strftime("%d.%m.%Y")
            t.to_excel(w, sheet_name=n)
            print(f"[LOG] Excel sayfası yazıldı: {n}, boyut={t.shape}")
        if not haftalik.empty:
            haftalik.index = haftalik.index.strftime("%d.%m.%Y")
            haftalik.to_excel(w, sheet_name="Haftalik_Kapanis")
            print(f"[LOG] Excel sayfası yazıldı: Haftalik_Kapanis, boyut={haftalik.shape}")
        else:
            print("[LOG] Haftalik_Kapanis boş olduğu için yazılmadı")

    print("✅ main_indis_fiyat.xlsx oluşturuldu")
except Exception as e:
    print("❌ main_indis_fiyat.xlsx oluşturulamadı:", e)
    traceback.print_exc()
