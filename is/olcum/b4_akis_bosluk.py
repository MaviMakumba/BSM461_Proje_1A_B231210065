# -*- coding: utf-8 -*-
"""B4 / K-10 — AKIŞ verisinde sensör başına gönderim aralığı, susma boşlukları ve geç verinin "susma gibi görünme" riski.

Çalıştırma (üretici bittikten sonra; konu K-04 ile sıfırlanmış, --hiz 2000):
  docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket b4 > kanit/b4/akis-bosluk-b4.txt
Ham kayıt: kanit/b4/akis-<etiket>-ham.csv (gitignore; betik yeniden üretir)
İki saat var:
  varış  = Kafka CreateTime (mesaj Kafka'ya ne zaman geldi — akış işinin "gördüğü" an)
  olay   = olay_zamani (ölçüm sensörde ne zaman alındı)
Soru: (1) sensör başına aralık kaç s, düzenli mi rastgele mi? (2) varışta uzun boşluk var mı, varsa olay saatinde de var mı?
      (varışta boşluk + olay saatinde yok → ağ gecikmesi; ikisinde de boşluk → gerçek susma)
      (3) geç gelenler bir sensörde topluca mı (ağ kopması) yoksa dağınık mı?
"""
import argparse
import csv
import json
import sys
import zlib
from datetime import datetime

import duckdb
from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, "araclar")
from ortak import KAFKA  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="sensorler")
ap.add_argument("--etiket", default="b4")
ap.add_argument("--ham-yok", action="store_true", help="ham CSV zaten var, Kafka'yı yeniden okuma")
a = ap.parse_args()
HAM = f"kanit/b4/akis-{a.etiket}-ham.csv"


def olay_ms(s):
    try:
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)
    except Exception:
        return None


if not a.ham_yok:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"b4-olcum-{datetime.now().timestamp()}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest", "enable.partition.eof": True})
    md = c.list_topics(a.konu, timeout=10).topics[a.konu].partitions
    c.assign([TopicPartition(a.konu, p, 0) for p in md])
    bitti, n = set(), 0
    with open(HAM, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["bolum", "ofset", "anahtar", "sensor_id", "varis_ms", "olay_ms", "icerik_crc"])
        while len(bitti) < len(md):
            for m in c.consume(5000, timeout=5):
                if m.error():
                    if m.error().code() == -191:  # _PARTITION_EOF
                        bitti.add(m.partition())
                    continue
                try:
                    o = json.loads(m.value())
                except Exception:
                    o = {}
                w.writerow([m.partition(), m.offset(), (m.key() or b"").decode(), o.get("sensor_id") or "",
                            m.timestamp()[1], olay_ms(o.get("olay_zamani") or ""), zlib.crc32(m.value())])
                n += 1
    c.close()
    print(f"# Kafka'dan okunan: {n} mesaj → {HAM}", file=sys.stderr)

con = duckdb.connect()
con.execute(f"""CREATE TABLE m AS SELECT * FROM read_csv('{HAM}', header=true,
  columns={{'bolum':'INT','ofset':'BIGINT','anahtar':'VARCHAR','sensor_id':'VARCHAR','varis_ms':'BIGINT','olay_ms':'BIGINT','icerik_crc':'BIGINT'}})""")
# Birebir tekrar = mesaj İÇERİĞİ aynı (crc). ⚠ (sensör, olay_zamani) tekil DEĞİL: üretici paket paket basıyor, paketteki
# ölçümler aynı milisaniyeyi taşıyor → aynı sensörün aynı ms'de farklı değerli iki ölçümü olabiliyor (K-12 için önemli).
# sensor_id'si boş kirli kayıtlar (Kafka anahtarı 'None' ya da boş) dışarıda.
con.execute("""CREATE TABLE t AS SELECT sensor_id, min(varis_ms) varis_ms, olay_ms, icerik_crc
  FROM m WHERE coalesce(sensor_id, '') <> '' AND olay_ms IS NOT NULL GROUP BY sensor_id, olay_ms, icerik_crc""")
# kenar etkisi: ilk 2 dk geriye tarihli geç olaylar seyrek, son 2 dk geç olaylar henüz gelmemiş → aralık analizinde kırpılır
con.execute("""CREATE TABLE kenar AS SELECT min(varis_ms) + 120000 AS bas, max(varis_ms) - 120000 AS bit FROM t""")
con.execute("CREATE TABLE t2 AS SELECT *, (varis_ms - olay_ms)/1000.0 AS gecikme FROM t")
con.execute("""CREATE TABLE gv AS SELECT sensor_id, varis_ms,
  (lead(varis_ms) OVER (PARTITION BY sensor_id ORDER BY varis_ms) - varis_ms)/1000.0 AS ara FROM t2
  WHERE varis_ms BETWEEN (SELECT bas FROM kenar) AND (SELECT bit FROM kenar)""")
con.execute("""CREATE TABLE go AS SELECT sensor_id, olay_ms,
  (lead(olay_ms) OVER (PARTITION BY sensor_id ORDER BY olay_ms) - olay_ms)/1000.0 AS ara FROM t2
  WHERE olay_ms BETWEEN (SELECT bas FROM kenar) AND (SELECT bit FROM kenar)""")
# yalnız ZAMANINDA gelenler (gecikme ≤ 5 s): geç veriyi akış işi henüz görmemişken sensör "susmuş" görünür mü?
con.execute("""CREATE TABLE gz AS SELECT sensor_id, varis_ms,
  (lead(varis_ms) OVER (PARTITION BY sensor_id ORDER BY varis_ms) - varis_ms)/1000.0 AS ara FROM t2 WHERE gecikme <= 5
  AND varis_ms BETWEEN (SELECT bas FROM kenar) AND (SELECT bit FROM kenar)""")


def yaz(baslik, sorgu):
    print(f"\n## {baslik}")
    r = con.execute(sorgu)
    kol = [d[0] for d in r.description]
    print(" | ".join(kol))
    for satir in r.fetchall():
        print(" | ".join(f"{v:.3f}" if isinstance(v, float) else str(v) for v in satir))


print(f"# B4 / K-10 — akış verisinde gönderim aralığı ve susma · etiket {a.etiket} · ham {HAM}")
yaz("Kapsam", """SELECT (SELECT count(*) FROM m) mesaj, (SELECT count(*) FROM m WHERE coalesce(sensor_id,'') = '') sensorsuz_kirli,
  (SELECT count(*) - count(DISTINCT (sensor_id, olay_ms, icerik_crc)) FROM m WHERE coalesce(sensor_id,'') <> '') birebir_tekrar,
  (SELECT count(*) FROM (SELECT sensor_id, olay_ms FROM t GROUP BY ALL HAVING count(*) > 1)) ayni_sensor_ayni_ms_farkli_deger_grup,
  (SELECT count(*) FROM t) ayri_olcum, (SELECT count(DISTINCT sensor_id) FROM t) sensor,
  (SELECT (max(varis_ms)-min(varis_ms))/1000.0 FROM t) sure_s""")
yaz("Sensör başına hız (ölçüm/s)", """
WITH r AS (SELECT sensor_id, count(*) / ((max(varis_ms)-min(varis_ms))/1000.0) hiz FROM t2 GROUP BY 1)
SELECT min(hiz) en_yavas, quantile_cont(hiz,0.5) medyan, max(hiz) en_hizli,
  arg_min(sensor_id, hiz) en_yavas_sensor, arg_max(sensor_id, hiz) en_hizli_sensor FROM r""")
for ad, tablo in [("VARIŞ saatine göre (bütün mesajlar)", "gv"), ("OLAY saatine göre", "go"),
                  ("VARIŞ saatine göre, yalnız zamanında gelenler (gecikme ≤ 5 s)", "gz")]:
    yaz(f"Aralık dağılımı — {ad} (s)", f"""
SELECT count(*) aralik, avg(ara) ort, quantile_cont(ara,0.5) p50, quantile_cont(ara,0.99) p99,
  quantile_cont(ara,0.9999) p9999, max(ara) en_uzun, stddev(ara)/avg(ara) degisim_katsayisi,
  count(*) FILTER (WHERE ara > 2) gt2s, count(*) FILTER (WHERE ara > 5) gt5s, count(*) FILTER (WHERE ara > 10) gt10s,
  count(*) FILTER (WHERE ara > 30) gt30s, count(*) FILTER (WHERE ara > 60) gt60s, count(*) FILTER (WHERE ara > 120) gt120s
FROM {tablo} WHERE ara IS NOT NULL""")
    yaz(f"En uzun 10 boşluk — {ad}", f"""
SELECT sensor_id, make_timestamp(({'olay_ms' if tablo == 'go' else 'varis_ms'})*1000) AS bas, ara FROM {tablo}
WHERE ara IS NOT NULL ORDER BY ara DESC LIMIT 10""")
yaz("Geç veri: gecikme dağılımı (varış − olay, s)", """
SELECT count(*) olcum, avg((gecikme > 5)::INT)*100 gec_yuzde, quantile_cont(gecikme,0.5) p50,
  quantile_cont(gecikme,0.85) p85, quantile_cont(gecikme,0.9) p90, quantile_cont(gecikme,0.99) p99, max(gecikme) en_cok,
  count(*) FILTER (WHERE gecikme < 0) negatif FROM t2""")
yaz("Geç veri sensörlere dağınık mı? (sensör başına geç pay %)", """
WITH r AS (SELECT sensor_id, avg((gecikme > 5)::INT)*100 p FROM t2 GROUP BY 1)
SELECT min(p) en_az, quantile_cont(p,0.5) medyan, max(p) en_cok FROM r""")
yaz("Geç veri topluca mı geliyor? Aynı sensörden aynı varış saniyesinde gelen GEÇ ölçüm sayısı", """
WITH r AS (SELECT sensor_id, varis_ms//1000 sn, count(*) k FROM t2 WHERE gecikme > 5 GROUP BY 1,2)
SELECT k AS ayni_saniyede_gec, count(*) kez FROM r GROUP BY 1 ORDER BY 1""")
yaz("Geç ölçümün olay anında, aynı sensörün zamanında gelen en yakın önceki ölçümü kaç s önce? (büyükse = sensör o arada 'sessiz' görünür)", """
WITH g AS (SELECT sensor_id, olay_ms FROM t2 WHERE gecikme > 5),
     z AS (SELECT sensor_id, olay_ms FROM t2 WHERE gecikme <= 5),
     j AS (SELECT (g.olay_ms - z.olay_ms)/1000.0 d FROM g ASOF LEFT JOIN z ON g.sensor_id = z.sensor_id AND g.olay_ms >= z.olay_ms)
SELECT count(*) gec_olcum, quantile_cont(d,0.5) p50, quantile_cont(d,0.99) p99, max(d) en_cok FROM j""")
# susma bölümleri kenara denk gelebilir → kırpılmamış aralıklarla (koşu boyunca tamamen içeride kalan boşluklar)
con.execute("""CREATE TABLE go_tam AS SELECT sensor_id, olay_ms,
  (lead(olay_ms) OVER (PARTITION BY sensor_id ORDER BY olay_ms) - olay_ms)/1000.0 AS ara FROM t2""")
con.execute("""CREATE TABLE gv_tam AS SELECT sensor_id, varis_ms,
  (lead(varis_ms) OVER (PARTITION BY sensor_id ORDER BY varis_ms) - varis_ms)/1000.0 AS ara FROM t2""")
yaz("SUSMA bölümleri: olay saatinde > 30 s boşluk (koşunun tamamı); aynı sensörün varış saatindeki en uzun boşluğu", """
WITH o AS (SELECT sensor_id, olay_ms o_bas, olay_ms + CAST(ara*1000 AS BIGINT) o_bit, ara FROM go_tam
           WHERE ara > 30 AND olay_ms >= (SELECT min(varis_ms) FROM t2)),
     v AS (SELECT sensor_id, varis_ms v_bas, ara v_ara FROM gv_tam WHERE ara > 30)
SELECT o.sensor_id, make_timestamp(o.o_bas*1000) son_olcum_olay_ani, round(o.ara,1) olay_boslugu_s,
  make_timestamp(v.v_bas*1000) son_varis_ani, round(v.v_ara,1) varis_boslugu_s,
  round((v.v_bas - o.o_bas)/1000.0,1) varis_saatinin_gecikmesi_s
FROM o LEFT JOIN v ON o.sensor_id = v.sensor_id AND v.v_bas BETWEEN o.o_bas AND o.o_bit ORDER BY o.o_bas""")
yaz("Susan sensörün son ölçümünden sonra gelen GEÇ mesajlar (susmayı varış saatinde geciktiren)", """
WITH o AS (SELECT sensor_id, olay_ms o_bas, olay_ms + CAST(ara*1000 AS BIGINT) o_bit FROM go_tam
           WHERE ara > 30 AND olay_ms >= (SELECT min(varis_ms) FROM t2))
SELECT o.sensor_id, count(t2.varis_ms) susmadan_sonra_varan_mesaj, round(max(t2.varis_ms - o.o_bas)/1000.0,1) son_varis_susmadan_s_sonra
FROM o LEFT JOIN t2 ON t2.sensor_id = o.sensor_id AND t2.varis_ms > o.o_bas AND t2.olay_ms <= o.o_bas
GROUP BY 1 ORDER BY 1""")
yaz("Sağlıklı sensörler (susma bölümü yok) — en uzun boşluk (yanlış alarm riskini belirler)", """
WITH sus AS (SELECT DISTINCT sensor_id FROM go_tam WHERE ara > 30 AND olay_ms >= (SELECT min(varis_ms) FROM t2))
SELECT 'olay saati' saat, count(DISTINCT sensor_id) sensor, max(ara) en_uzun, quantile_cont(ara,0.99999) p99999 FROM go WHERE sensor_id NOT IN (SELECT sensor_id FROM sus)
UNION ALL SELECT 'varis saati (hepsi)', count(DISTINCT sensor_id), max(ara), quantile_cont(ara,0.99999) FROM gv WHERE sensor_id NOT IN (SELECT sensor_id FROM sus)
UNION ALL SELECT 'varis saati (zamaninda)', count(DISTINCT sensor_id), max(ara), quantile_cont(ara,0.99999) FROM gz WHERE sensor_id NOT IN (SELECT sensor_id FROM sus)""")
