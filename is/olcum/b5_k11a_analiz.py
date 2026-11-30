# -*- coding: utf-8 -*-
"""B5 / K-11a — yazma biçimlerinin karşılaştırması (b5_k11a_deneyi.sh çıktılarından).

Çalıştırma: docker compose exec araclar python -X utf8 is/olcum/b5_k11a_analiz.py
İlk 15 yığın ısınma sayılır ve dışarıda bırakılır (Spark ilk yığınlarda plan derler, Kafka konusu yeni açılmış).
Yığın süresi > trigger (2 s) ise bir sonraki yığın gecikir → uyarı süresi ≈ trigger + yığın süresi (K-08).
"""
import duckdb

con = duckdb.connect()
r = con.sql("""
WITH y AS (SELECT *, row_number() OVER (PARTITION BY etiket, sorgu ORDER BY yigin) sira
           FROM read_csv('kanit/b5/k11a-yiginlar.csv', header=true, auto_detect=true))
SELECT etiket, any_value(sink) sink, sorgu, count(*) yigin, round(median(girdi_satir)) girdi_medyan,
       round(median(toplam_ms)) toplam_ms_medyan, round(quantile_cont(toplam_ms, 0.95)) toplam_ms_p95, max(toplam_ms) toplam_ms_en_cok,
       round(median(yazma_s), 3) yazma_s_medyan, round(quantile_cont(yazma_s, 0.95), 3) yazma_s_p95, max(yazma_s) yazma_s_en_cok,
       round(100.0 * count(*) FILTER (WHERE toplam_ms > 2000) / count(*), 1) yuzde_2s_asan
FROM y WHERE sira > 15 GROUP BY etiket, sorgu ORDER BY etiket, sorgu""")
satirlar = ["# K-11a · A1 yazma biçimi ↔ yığın süresi (ilk 15 yığın hariç) · trigger 2 s · üretici --hiz 2000", "",
            " | ".join(r.columns)] + [" | ".join("" if v is None else str(v) for v in x) for x in r.fetchall()]
satirlar += ["", "## S3'teki tablo klasörü (deney sonunda)"] + open("kanit/b5/k11a-dosyalar.txt", encoding="utf-8").read().splitlines()
metin = "\n".join(satirlar)
print(metin)
open("kanit/b5/k11a-sonuc.txt", "w", encoding="utf-8").write(metin + "\n")
