# -*- coding: utf-8 -*-
"""B4 / K-10 — A2 yarışının analizi: her yöntemin alarmlarını Kafka'daki GERÇEK susmalarla eşler.

Çalıştırma: docker compose exec -T araclar python -X utf8 is/olcum/b4_a2_analiz.py --etiket yaris1 --yok-say sensor-001
            > kanit/b4/a2-sonuc-yaris1.txt
Girdi : kanit/b4/a2-alarmlar.csv (a2_susan.py) · kanit/b4/akis-<etiket>-ham.csv (b4_akis_bosluk.py)
Gerçek susma (olay saatine göre, içerik tekrarları atılmış):
  ortada   : aynı sensörün ardışık iki ölçümü arasında > 30 s
  başta    : koşu başladığında zaten susuyordu: ilk ölçüm koşu başından > 30 s sonra YA DA > 30 s'lik boşluk koşu başını kesiyor
             (koşu başında geriye tarihli geç ölçümler gelir → boşluğun başı koşudan önceye düşer)
  sonda    : sensörün son ölçümü koşu sonundan > 30 s önce (koşu bittiğinde hâlâ susuyordu)
  dışlanan : --yok-say sensörü (Kafka'da var, A2 girişinde atıldı → "hiç göndermeyen sensör")
Alarm doğru = alarm anı (t_bitti) gerçek susma aralığında (+10 s pay). Gecikme = t_bitti − son gerçek ölçüm (olay saati;
üretici ve Spark aynı makinenin saatini kullanır). Koşu sonu = son 30 s'de doğrulanamayan alarm. Yanlış = geri kalan.
"""
import argparse
import csv
from collections import defaultdict

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--yok-say", default="sensor-001")
ap.add_argument("--esik-susma-s", type=float, default=30.0)
a = ap.parse_args()
E = int(a.esik_susma_s * 1000)

olay = defaultdict(set)
t0 = tson = None
for r in csv.DictReader(open(f"kanit/b4/akis-{a.etiket}-ham.csv", encoding="utf-8")):
    if not r["sensor_id"] or not r["olay_ms"]:
        continue
    v = int(r["varis_ms"])
    t0 = v if t0 is None else min(t0, v)
    tson = v if tson is None else max(tson, v)
    olay[r["sensor_id"]].add(int(r["olay_ms"]))

susma = []   # (tur, sensor, bas_ms, bit_ms)
for s, k in olay.items():
    L = sorted(k)
    if s == a.yok_say:
        susma.append(("dışlanan", s, t0, tson))
        continue
    if L[0] - t0 > E:
        susma.append(("başta", s, t0, L[0]))
    for x, y in zip(L, L[1:]):
        if y - x > E and y > t0:       # koşu başını kesen boşluk da (geriye tarihli geç ölçümler x'i koşu öncesine koyar)
            susma.append(("ortada" if x >= t0 else "başta", s, x, y))
    if tson - L[-1] > E:
        susma.append(("sonda", s, L[-1], tson))
susma.sort(key=lambda z: z[2])

alarm = [r for r in csv.DictReader(open("kanit/b4/a2-alarmlar.csv", encoding="utf-8")) if r["etiket"] == a.etiket]
print(f"# B4 / K-10 — A2 yarışı · etiket {a.etiket} · koşu {(tson - t0) / 1000:.0f} s · eşik {alarm[0]['esik_s'] if alarm else '?'} s"
      f" · gerçek susma {len(susma)} · alarm satırı {len(alarm)}")
print("\n## Gerçek susmalar (Kafka verisinden, olay saati)")
print("tur | sensor | son_olcum | donus | sure_s")
for tur, s, x, y in susma:
    import time as _t
    print(f"{tur} | {s} | {_t.strftime('%H:%M:%S', _t.gmtime(x / 1000))} | {_t.strftime('%H:%M:%S', _t.gmtime(y / 1000))} | {(y - x) / 1000:.1f}")


def eslestir(s, t_ms):
    for z in susma:
        if z[1] == s and z[2] - 1000 <= t_ms <= z[3] + 10000:
            return z
    return None


print("\n## Yöntem karşılaştırması")
print("yontem | sustu_alarm | dogru | yanlis | kosu_sonu | kacirilan (tur:sensor) | gecikme_s ortada (min/medyan/maks) | donus_gecikme_s (maks)")
ayrinti = {}
for y in ("tablo", "durum"):
    sus = [r for r in alarm if r["yontem"] == y and r["tur"] == "sustu"]
    don = [r for r in alarm if r["yontem"] == y and r["tur"] == "dondu"]
    dogru, yanlis, son = [], [], []
    for r in sus:
        t = float(r["t_bitti"]) * 1000
        z = eslestir(r["sensor_id"], t)
        if z:
            dogru.append((z, t))
        elif t > tson - 30000:
            son.append(r)
        else:
            yanlis.append(r)
    bulunan = {z for z, _ in dogru}
    kacan = [z for z in susma if z not in bulunan]
    gec = sorted((t - z[2]) / 1000 for z, t in dogru if z[0] == "ortada")
    dg = []
    for r in don:
        t = float(r["t_bitti"]) * 1000
        for z in susma:
            if z[1] == r["sensor_id"] and z[0] in ("ortada", "başta") and abs(t - z[3]) < 30000:
                dg.append((t - z[3]) / 1000)
    med = gec[len(gec) // 2] if gec else float("nan")
    print(f"{y} | {len(sus)} | {len(dogru)} | {len(yanlis)} | {len(son)} | {', '.join(f'{z[0]}:{z[1]}' for z in kacan) or '-'} | "
          f"{(gec[0] if gec else float('nan')):.1f} / {med:.1f} / {(gec[-1] if gec else float('nan')):.1f} | {max(dg) if dg else float('nan'):.1f}")
    ayrinti[y] = {z: t for z, t in dogru}
    for r in yanlis:
        print(f"   yanlış: {r['sensor_id']} @ {float(r['t_bitti']) - t0 / 1000:.0f}. s")

print("\n## Susma başına alarm gecikmesi (s, son gerçek ölçümden alarma; başta/dışlanan için koşu başından)")
print("tur | sensor | sure_s | tablo | durum | fark (durum − tablo)")
for z in susma:
    tb, du = ayrinti["tablo"].get(z), ayrinti["durum"].get(z)
    taban = max(z[2], t0)            # başta/dışlanan: koşu başından
    f = lambda t: f"{(t - taban) / 1000:.1f}" if t else "YOK"
    fark = f"{(du - tb) / 1000:.1f}" if tb and du else "-"
    print(f"{z[0]} | {z[1]} | {(z[3] - z[2]) / 1000:.0f} | {f(tb)} | {f(du)} | {fark}")
