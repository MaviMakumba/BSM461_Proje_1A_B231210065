# -*- coding: utf-8 -*-
"""B8 / K-17 — Kafka kesintisi deneyinin Kafka tarafı analizi: ne kayboldu, ne geç geldi, watermark'a takılan var mı?

Çalıştırma (b8_kesinti_deneyi.sh çağırır; önce b4_akis_bosluk.py ham CSV'yi üretmiş olmalı):
  docker compose exec -T araclar python -X utf8 is/olcum/b8_kesinti_analiz.py --etiket k17a --durdur 1733300000.0 --hazir 1733300031.2
Girdi: kanit/b4/akis-<etiket>-ham.csv (bolum, ofset, anahtar, sensor_id, varis_ms, olay_ms, icerik_crc)
  Konu --zaman-tipi LogAppendTime ile kurulmuş olmalı → varis_ms = Kafka'nın mesajı YAZDIĞI an (CreateTime'da üreticinin produce() anı
  olurdu ve kuyrukta bekleyen mesaj "zamanında" görünürdü).
Saatler: --durdur = `docker compose stop kafka` komutunun verildiği an · --hazir = Kafka'nın yeniden "healthy" olduğu an (duvar saati, s).
Üretici ve Kafka aynı makinenin saatini kullanır.

Çıktılar
  1. Kapsam: mesaj, ayrı ölçüm (içerik tekrarları atılmış), birebir tekrar.
  2. Varış boşluğu: Kafka'nın hiç mesaj yazmadığı en uzun aralık (beklenen ≈ kesinti).
  3. Olay saatine göre 5 s'lik dilimler: dilimdeki ölçüm sayısı ve bunların kaçı Kafka'ya kesintiden SONRA yazıldı (kuyrukta bekleyen).
     Delik = ölçüm sayısı kesinti öncesi 60 s'nin medyanının yarısından az olan saniyeler (üretici o saniyelerin ölçümünü Kafka'ya ulaştıramadı).
  4. Kuyrukta bekleyenler (olay saati varış boşluğunun içinde): sayı ve bekleme (varış − olay) dağılımı.
  5. Watermark (2,5 dk, K-13) yaklaşık benzetimi: mesajlar varış sırasıyla; her mesajda watermark = 2 s öncesine kadar varan mesajların en büyük
     olay saati − 150 s (Spark watermark'ı bir önceki yığının sonunda günceller; 2 s = A1 yığını). Olay saati watermark'ın gerisinde kalan
     mesaj pencere yolunda (tablo) atılırdı. Uyarı yolu (Update kipi) da aynı watermark'ı kullanır (K-13).
"""
import argparse
import csv
import statistics
from bisect import bisect_right
from collections import Counter

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--durdur", type=float, required=True, help="kafka stop komutunun verildiği an (epoch s)")
ap.add_argument("--hazir", type=float, required=True, help="Kafka yeniden healthy (epoch s)")
ap.add_argument("--watermark-s", type=float, default=150.0)
ap.add_argument("--yigin-s", type=float, default=2.0)
ap.add_argument("--uretici-toplam", type=int, default=None, help="üreticinin kendi saydığı olay (✓ toplam satırı); varsa kayıp = bu − Kafka")
a = ap.parse_args()
D_MS, H_MS = int(a.durdur * 1000), int(a.hazir * 1000)

ham = []
for r in csv.DictReader(open(f"kanit/b4/akis-{a.etiket}-ham.csv", encoding="utf-8")):
    ham.append((int(r["varis_ms"]), int(r["olay_ms"]) if r["olay_ms"] else None, r["anahtar"], int(r["icerik_crc"])))
ham.sort()
gorulen, olcum = set(), []          # olcum = içerik tekrarı atılmış (ilk varış) ölçümler
for v, o, k, c in ham:
    if o is None or (k, o, c) in gorulen:
        continue
    gorulen.add((k, o, c))
    olcum.append((v, o))


def s(ms):
    return f"{(ms - D_MS) / 1000:+.1f} s"


print(f"# B8 / K-17 — Kafka kesintisi · etiket {a.etiket} · saatler 'kafka stop' anına göre (+ sonra, − önce)")
print(f"# kafka stop → healthy: {(H_MS - D_MS) / 1000:.1f} s")
print("\n## 1. Kapsam")
print(f"mesaj {len(ham)} · ayrı ölçüm {len(olcum)} · birebir tekrar ya da olay saatsiz {len(ham) - len(olcum)}")
if a.uretici_toplam is not None:
    print(f"KAYIP = üretici {a.uretici_toplam} − Kafka'daki ayrı ölçüm {len(olcum)} = {a.uretici_toplam - len(olcum)}")
print(f"ilk varış {s(ham[0][0])} · son varış {s(ham[-1][0])} · son olay saati {s(max(o for _, o in olcum))}")

print("\n## 2. Varış boşluğu (Kafka'nın hiç yazmadığı en uzun 3 aralık)")
bosluk = sorted(((ham[i + 1][0] - ham[i][0], ham[i][0], ham[i + 1][0]) for i in range(len(ham) - 1)), reverse=True)[:3]
for uz, b, e in bosluk:
    print(f"{uz / 1000:7.1f} s · {s(b)} → {s(e)}")
G_BAS, G_BIT = bosluk[0][1], bosluk[0][2]
if ham[-1][0] < H_MS:               # üretici kesintide öldüyse Kafka geri gelince hiç mesaj yazılmaz → boşluk koşu sonuna kadar sürer
    G_BAS, G_BIT = ham[-1][0], 10 ** 15
    print(f"⚠ Kafka geri geldikten sonra hiç mesaj yazılmadı: son varış {s(ham[-1][0])}, healthy {s(H_MS)}")

print("\n## 3. Olay saatine göre 5 s'lik dilimler (kesinti çevresi)")
sn = Counter(o // 1000 for _, o in olcum)
sonra = Counter(o // 1000 for v, o in olcum if v >= G_BIT)
onceki = [sn[t] for t in range(D_MS // 1000 - 70, D_MS // 1000 - 10)]
taban = statistics.median(onceki) if onceki else 0
print(f"taban (kesintiden önceki 60 s, saniye başına medyan ölçüm): {taban:.0f}")
print("dilim_bas | olcum | kesintiden_sonra_yazilan")
bas = (D_MS // 1000 - 20) // 5 * 5
son_olay_sn = max(o for _, o in olcum) // 1000
for t in range(bas, min(son_olay_sn, H_MS // 1000 + 60) + 1, 5):
    n = sum(sn[x] for x in range(t, t + 5))
    m = sum(sonra[x] for x in range(t, t + 5))
    print(f"{(t * 1000 - D_MS) / 1000:+6.0f} s | {n:6d} | {m:6d}")
delik = [t for t in range(D_MS // 1000 - 5, son_olay_sn + 1) if sn[t] < taban / 2]
if delik:
    print(f"delik: {len(delik)} saniye · ilk {(delik[0] * 1000 - D_MS) / 1000:+.0f} s · son {(delik[-1] * 1000 - D_MS) / 1000:+.0f} s "
          f"· tahmini eksik ölçüm ≈ {sum(max(0, taban - sn[t]) for t in delik):.0f} (taban × saniye − gelen)")
else:
    print("delik: yok (kesinti çevresinde her saniyenin ölçümü tabanın en az yarısı kadar)")
print("(not: tek saniyelik düşüşler kesintiden önce de görülür: üretici her turda 1 s uyur + üretim süresi → ~40 s'de bir saniye kayar;")
print(" delik sayısı kaybın kanıtı değildir — kayıp yukarıdaki üretici ↔ Kafka karşılaştırmasıdır)")
print(f"(not: koşu sonundaki saniyeler geç verinin henüz gelmemesi yüzünden doğal olarak azalır; son olay saati {s(son_olay_sn * 1000)})")

print("\n## 4. Kuyrukta bekleyenler (olay saati varış boşluğunun içinde, Kafka'ya boşluktan sonra yazılan)")
bek = sorted((v - o) / 1000 for v, o in olcum if G_BAS <= o < G_BIT and v >= G_BIT)
if bek:
    q = statistics.quantiles(bek, n=100)
    print(f"sayı {len(bek)} · bekleme en az {bek[0]:.1f} s · medyan {statistics.median(bek):.1f} s · p99 {q[98]:.1f} s · en çok {bek[-1]:.1f} s")
    print(f"boşluktan sonraki ilk 10 s'de yazılan mesaj: {sum(1 for v, _, _, _ in ham if G_BIT <= v < G_BIT + 10000)}")
else:
    print("yok (kesinti sırasında üretilen ölçüm Kafka'ya hiç ulaşmadı)")

print(f"\n## 5. Watermark benzetimi ({a.watermark_s:.0f} s, yığın {a.yigin_s:.0f} s)")
varis = [v for v, _ in olcum]
enb, ek = [], None                   # enb[i] = ilk i+1 mesajın en büyük olay saati (varış sırasıyla)
for _, o in olcum:
    ek = o if ek is None else max(ek, o)
    enb.append(ek)
atilan = []
for v, o in olcum:
    j = bisect_right(varis, v - a.yigin_s * 1000) - 1
    if j >= 0 and o < enb[j] - a.watermark_s * 1000:
        atilan.append((v, o))
print(f"watermark'ın gerisinde kalan ölçüm: {len(atilan)} / {len(olcum)} (%{100 * len(atilan) / len(olcum):.3f})")
for ad, kosul in [("kesintiden önce varan", lambda v: v < G_BAS), ("boşluktan sonraki ilk 60 s'de varan", lambda v: G_BIT <= v < G_BIT + 60000),
                  ("daha sonra varan", lambda v: v >= G_BIT + 60000)]:
    n = sum(1 for v, _ in olcum if kosul(v))
    k = sum(1 for v, _ in atilan if kosul(v))
    print(f"  {ad}: {k} / {n}")
