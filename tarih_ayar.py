import pandas as pd
from datetime import datetime, time, timedelta
import pytz

DEFAULT_GUN_SAYISI = 500
KAPANIS_ZAMANI = time(18, 25)

def secili_tarihleri_bul(csv_tarihleri, hedef=DEFAULT_GUN_SAYISI):
    now_tr = datetime.now(pytz.timezone("Europe/Istanbul"))
    today = now_tr.date()

    if now_tr.timetz().replace(tzinfo=None) < KAPANIS_ZAMANI:
        efektif_tarih = today - timedelta(days=1)
    else:
        efektif_tarih = today

    tarihler = sorted(
        pd.to_datetime(
            [str(x).strip() for x in csv_tarihleri if str(x).strip()],
            dayfirst=True,
            errors="coerce",
        )
    )
    liste = sorted({t.date() for t in tarihler if t.date() <= efektif_tarih})
    if not liste:
        return []

    ilk = efektif_tarih if efektif_tarih in liste else max(liste)
    idx = liste.index(ilk)
    start = max(0, idx - hedef + 1)
    secili = liste[start : idx + 1]
    return [d.strftime("%d.%m.%Y") for d in secili]
