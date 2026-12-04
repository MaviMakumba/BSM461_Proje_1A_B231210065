# -*- coding: utf-8 -*-
"""B8 / K-19 — Tepe yük özeti: etiket başına yığın süreleri (ilk 15 yığın hariç, ısınma), trigger'ı aşan yığın oranı, bellek tepesi.
Kullanım: python -X utf8 is/olcum/b8_tepe_ozet.py k19a k19b k19c > kanit/b8/tepe-ozet.txt
Girdi: kanit/b8/tepe-yiginlar.csv (A1/A2 --ilerleme-kayit), kanit/b8/tepe-<etiket>-bellek.csv (docker stats, 10 s'de bir)."""
import csv, re, statistics, sys
from collections import defaultdict

TRIGGER_MS = {"alarm": 2000, "a2": 1000}           # A1 uyarı 2 s, A2 yoklama 1 s (K-08, K-10b)
yig = defaultdict(list)
for r in csv.DictReader(open("kanit/b8/tepe-yiginlar.csv", encoding="utf-8")):
    yig[(r["etiket"], r["sorgu"])].append(r)

def p(v, q):
    v = sorted(v); return v[min(len(v) - 1, int(q * len(v)))]

def gib(s):
    m = re.match(r"([\d.]+)(GiB|MiB|KiB|B)", s.strip()); x = float(m.group(1))
    return x * {"GiB": 1, "MiB": 1 / 1024, "KiB": 1 / 1024**2, "B": 1 / 1024**3}[m.group(2)]

print("# B8 / K-19 tepe yük özeti · ilk 15 yığın hariç · yığın süresi = Spark durationMs.triggerExecution")
print("etiket | sorgu | yığın | girdi medyan | ms medyan / p95 / en çok | trigger'ı aşan")
for et in sys.argv[1:]:
    for sorgu in ("alarm", "alarm_tablo", "sayim", "a2", "a2_tablo"):
        rr = yig.get((et, sorgu), [])[15 if sorgu in TRIGGER_MS else 1:]
        if not rr:
            continue
        ms = [int(r["toplam_ms"]) for r in rr if r["toplam_ms"]] or [round(float(r["yazma_s"]) * 1000) for r in rr if r["yazma_s"]]
        if not ms:
            continue                                   # a2_tablo: yığın değil, arka plan yazması (yazma_s)
        gir = [int(r["girdi_satir"]) for r in rr if r["girdi_satir"]]
        asan = f"%{100 * sum(m > TRIGGER_MS[sorgu] for m in ms) / len(ms):.1f}" if sorgu in TRIGGER_MS else "-"
        print(f"{et} | {sorgu} | {len(ms)} | {statistics.median(gir) if gir else '-'} | "
              f"{statistics.median(ms):.0f} / {p(ms, .95)} / {max(ms)} | {asan}")
print("\n## Bellek tepesi (docker stats, GiB) · kit sınırı 6,62 GiB")
print("etiket | spark en çok | spark medyan | kit toplamı en çok (aynı an) | spark CPU en çok")
for et in sys.argv[1:]:
    an = defaultdict(dict); cpu = []
    for r in csv.DictReader(open(f"kanit/b8/tepe-{et}-bellek.csv", encoding="utf-8")):
        an[r["zaman"]][r["konteyner"]] = gib(r["bellek"].split("/")[0])
        if r["konteyner"].endswith("spark"):
            cpu.append(float(r["cpu"].rstrip("%")))
    sp = [v.get("bsm461-spark", 0) for v in an.values()]
    print(f"{et} | {max(sp):.2f} | {statistics.median(sp):.2f} | {max(sum(v.values()) for v in an.values()):.2f} | %{max(cpu):.0f}")
