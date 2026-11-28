# -*- coding: utf-8 -*-
"""B4 / K-10 — Susma eşiği benzetimi: kaydedilmiş akış verisini 2 s'lik yığınlarla (K-08) yeniden oynatır.

Çalıştırma: docker compose exec -T araclar python -X utf8 is/olcum/b4_esik_benzetim.py --etiket b4 > kanit/b4/esik-benzetim-b4.txt
Girdi : kanit/b4/akis-<etiket>-ham.csv (b4_akis_bosluk.py yazar)
Model (yöntem B'nin mantığı; yöntem A'da olay saati zaman aşımı aynı kuralı verir):
  her yığın sonunda (varış saatine göre t_k):  son[s] = sensörün şimdiye kadar görülen en büyük olay_zamani
  şimdi = (a) bütün sensörlerdeki en büyük olay_zamani  (K-10 seçimi)  ·  (b) duvar saati t_k (karşılaştırma için)
  susuyor = şimdi − son[s] > eşik   → sensör susmaya geçtiği ilk yığında 1 alarm
Gerçek susma = olay saatinde > 30 s boşluk (b4_akis_bosluk.py ile bulundu). Gecikme = alarm yığını − sensörün son ölçümü (olay).
Doğru alarm = alarm yığını gerçek susma aralığının [son ölçüm, dönüş] içinde (son ölçüm geç gelebilir → alarm anındaki 'son' daha eski).
Koşu sonu = son 30 s'deki alarm: susma başlamış olabilir ama 30 s kuralıyla doğrulanamaz → ayrı sayılır. Yanlış alarm = geri kalan. Yığın işleme süresi (~1 s, B3) eklenmez → gerçek gecikme ≈ +1 s.
"""
import argparse
import csv
from collections import defaultdict

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="b4")
ap.add_argument("--yigin-ms", type=int, default=2000)
ap.add_argument("--esikler", default="2.5,3,5,10,30")
a = ap.parse_args()
ESIK = [float(x) for x in a.esikler.split(",")]

gorulen = set()
satir = []
for r in csv.DictReader(open(f"kanit/b4/akis-{a.etiket}-ham.csv", encoding="utf-8")):
    if not r["sensor_id"] or not r["olay_ms"]:
        continue
    k = (r["sensor_id"], r["olay_ms"], r["icerik_crc"])
    if k in gorulen:          # birebir tekrar (içerik aynı)
        continue
    gorulen.add(k)
    satir.append((int(r["varis_ms"]), r["sensor_id"], int(r["olay_ms"])))
satir.sort()
t0, tson = satir[0][0], satir[-1][0]

# gerçek susmalar: olay saatinde > 30 s boşluk
olaylar = defaultdict(list)
for _, s, o in satir:
    olaylar[s].append(o)
susma = []   # (sensor, son_olcum_ms, donus_ms)
for s, L in olaylar.items():
    L.sort()
    for x, y in zip(L, L[1:]):
        if y - x > 30000 and x >= t0:
            susma.append((s, x, y))
print(f"# B4 / K-10 — eşik benzetimi · {len(satir)} ölçüm · {(tson - t0) / 1000:.0f} s · yığın {a.yigin_ms} ms · "
      f"gerçek susma {len(susma)}: " + ", ".join(f"{s} {d / 1000:.0f} s" for s, x, y in susma for d in [y - x]))
ISINMA = 120000   # ilk 2 dk: geriye tarihli geç olaylar yüzünden 'son' henüz oturmamış → alarmlar ayrıca sayılır


def gercek(s, t):
    for ss, x, y in susma:
        if s == ss and x <= t <= y + a.yigin_ms:
            return x
    return None


print("\nsimdi | esik_s | alarm | dogru | yanlis | yanlis(isinma) | kosu_sonu | kacirilan | gecikme_s (her susma: alarm yigini − gercek son olcum)")
for simdi_turu in ("olay", "duvar"):
    for e in ESIK:
        E = int(e * 1000)
        son, sus, alarm = {}, set(), []
        i, t = 0, t0 + a.yigin_ms
        while t <= tson + a.yigin_ms:
            while i < len(satir) and satir[i][0] <= t:
                _, s, o = satir[i]
                if o > son.get(s, -1):
                    son[s] = o
                i += 1
            simdi = max(son.values()) if simdi_turu == "olay" else t
            for s, so in son.items():
                if simdi - so > E:
                    if s not in sus:
                        sus.add(s)
                        alarm.append((t, s, so))
                else:
                    sus.discard(s)
            t += a.yigin_ms
        dogru = [(t, s, gercek(s, t)) for t, s, so in alarm if gercek(s, t) is not None]
        ds = {(t, s) for t, s, _ in dogru}
        kalan = [x for x in alarm if (x[0], x[1]) not in ds]
        ks = [x for x in kalan if x[0] > tson - 30000]
        yi = [x for x in kalan if x[0] - t0 < ISINMA and x not in ks]
        yanlis = [x for x in kalan if x not in ks and x not in yi]
        bulunan = {s for _, s, _ in dogru}
        kacan = [s for s, _, _ in susma if s not in bulunan]
        gec = ", ".join(f"{s} {(t - x) / 1000:.1f}" for t, s, x in dogru)
        print(f"{simdi_turu} | {e} | {len(alarm)} | {len(dogru)} | {len(yanlis)} | {len(yi)} | {len(ks)} | {len(kacan)} | {gec}")
        if yanlis and e >= 2.5 and simdi_turu == "olay":
            print("   yanlis ornek: " + "; ".join(f"{s} @{(t - t0) / 1000:.0f}s bosluk {(t - so) / 1000:.1f}" for t, s, so in yanlis[:5]))
