# -*- coding: utf-8 -*-
"""B4 / K-10 — Toplu (14 gün) veride sensör başına gönderim aralığı ve SUSMA boşlukları (üretici koduna bakmadan, veriden).

Çalıştırma: docker compose exec -T araclar python -X utf8 is/olcum/b4_toplu_bosluk.py > kanit/b4/toplu-bosluk.txt
Girdi : s3://ham/iot/tarih=*/*.jsonl (K-15: --son-gun 2026-11-23) + s3://ham/boyut/iot/sensorler.csv
Tanımlar:
  aralık  = aynı sensörün olay_zamani'na göre sıralı iki ardışık ölçümü arasındaki süre (birebir tekrarlar DISTINCT ile atılır)
  boşluk  = sensörün kendi ortalama aralığının k katından uzun aralık (k = 5, 10, 20)
Soru: sensörler düzenli mi gönderiyor (sabit aralık) yoksa rastgele mi? Uzun susmalar var mı, varsa kimde, ne kadar, ne sıklıkta?
Not: toplu veride geç veri yoktur (hepsi S3'te) → buradaki boşluk gerçek "üretilmemiş ölçüm"dür.
"""
import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
            "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';")

con.execute("""
CREATE TABLE t AS
SELECT DISTINCT sensor_id, TRY_CAST(olay_zamani AS TIMESTAMP) z
FROM read_json('s3://ham/iot/tarih=*/*.jsonl', format='newline_delimited',
               columns={'olay_zamani':'VARCHAR','sensor_id':'VARCHAR'})
WHERE sensor_id IS NOT NULL AND sensor_id <> '' AND TRY_CAST(olay_zamani AS TIMESTAMP) IS NOT NULL""")
con.execute("CREATE TABLE s AS SELECT * FROM read_csv('s3://ham/boyut/iot/sensorler.csv', header=true)")
con.execute("""
CREATE TABLE g AS
SELECT sensor_id, z, epoch(lead(z) OVER (PARTITION BY sensor_id ORDER BY z) - z) AS ara
FROM t""")
con.execute("""
CREATE TABLE ss AS
SELECT sensor_id, count(*) n, min(z) ilk, max(z) son, avg(ara) ort, median(ara) med,
       quantile_cont(ara, 0.99) p99, max(ara) en_uzun, stddev(ara) ss
FROM g GROUP BY sensor_id""")

def yaz(baslik, sorgu):
    print(f"\n## {baslik}")
    r = con.execute(sorgu)
    kol = [d[0] for d in r.description]
    print(" | ".join(kol))
    for satir in r.fetchall():
        print(" | ".join(f"{v:.2f}" if isinstance(v, float) else str(v) for v in satir))

print("# B4 / K-10 — toplu veride sensör başına gönderim aralığı ve susma boşlukları")
yaz("Kapsam", """
SELECT (SELECT count(*) FROM s) AS listede_sensor, (SELECT count(DISTINCT sensor_id) FROM t) AS veride_sensor,
       (SELECT count(*) FROM t) AS ayri_olcum, (SELECT min(z) FROM t) AS ilk, (SELECT max(z) FROM t) AS son""")
yaz("Listede olup veride hiç olmayan / veride olup listede olmayan sensör", """
SELECT 'listede var, veride yok' AS tur, count(*) n, string_agg(sensor_id, ',') ornek FROM s WHERE sensor_id NOT IN (SELECT sensor_id FROM t)
UNION ALL
SELECT 'veride var, listede yok', count(DISTINCT sensor_id), string_agg(DISTINCT sensor_id, ',') FROM t WHERE sensor_id NOT IN (SELECT sensor_id FROM s)""")
yaz("Aralık dağılımı — bütün sensörler (s)", """
SELECT count(*) aralik_sayisi, avg(ara) ort, quantile_cont(ara,0.5) p50, quantile_cont(ara,0.9) p90,
       quantile_cont(ara,0.99) p99, quantile_cont(ara,0.999) p999, max(ara) en_uzun,
       stddev(ara)/avg(ara) AS degisim_katsayisi
FROM g WHERE ara IS NOT NULL""")
yaz("Düzenli mi rastgele mi? (değişim katsayısı ≈ 0 → sabit saat; ≈ 1 → rastgele/Poisson)", """
SELECT round(ss/ort, 1) AS dk_kovasi, count(*) sensor FROM ss GROUP BY 1 ORDER BY 1""")
yaz("Sensör başına ortalama aralık dağılımı (s)", """
SELECT min(ort) en_kisa, quantile_cont(ort,0.5) medyan, max(ort) en_uzun, min(n) en_az_olcum, max(n) en_cok_olcum FROM ss""")
yaz("Sensör başına ortalama aralık — modele ve kurulum yılına göre", """
SELECT s.model, count(*) sensor, avg(ss.ort) ort_aralik, avg(ss.en_uzun) ort_en_uzun_bosluk, max(ss.en_uzun) en_uzun_bosluk
FROM ss JOIN s USING (sensor_id) GROUP BY 1 ORDER BY 1""")
yaz("Kendi ortalamasının k katından uzun boşluk sayısı (bütün sensörler, 14 gün)", """
SELECT count(*) FILTER (WHERE g.ara > 5*ss.ort) k5, count(*) FILTER (WHERE g.ara > 10*ss.ort) k10,
       count(*) FILTER (WHERE g.ara > 20*ss.ort) k20, count(*) FILTER (WHERE g.ara > 3600) bir_saatten_uzun
FROM g JOIN ss USING (sensor_id) WHERE g.ara IS NOT NULL""")
yaz("En uzun 25 boşluk", """
SELECT g.sensor_id, s.model, s.kurulum_yili, s.bolge, g.z AS bosluk_bas, round(g.ara/60, 1) AS dk, round(g.ara/ss.ort, 1) AS kat
FROM g JOIN ss USING (sensor_id) JOIN s USING (sensor_id) WHERE g.ara IS NOT NULL ORDER BY g.ara DESC LIMIT 25""")
yaz("Boşluğu (>10× kendi ortalaması) olan sensör sayısı ve boşluk süreleri", """
SELECT count(DISTINCT g.sensor_id) sensor, count(*) bosluk, min(g.ara)/60 en_kisa_dk, median(g.ara)/60 medyan_dk, max(g.ara)/60 en_uzun_dk
FROM g JOIN ss USING (sensor_id) WHERE g.ara > 10*ss.ort""")
yaz("Sensörün verisi erken bitiyor / geç başlıyor mu? (ilk/son ölçümün genel uçlardan uzaklığı, saat)", """
SELECT sensor_id, round(epoch(ilk - (SELECT min(z) FROM t))/3600, 1) AS gec_baslama_saat,
       round(epoch((SELECT max(z) FROM t) - son)/3600, 1) AS erken_bitis_saat
FROM ss ORDER BY greatest(epoch(ilk - (SELECT min(z) FROM t)), epoch((SELECT max(z) FROM t) - son)) DESC LIMIT 10""")
