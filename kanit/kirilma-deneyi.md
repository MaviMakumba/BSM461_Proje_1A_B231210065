# Kırılma deneyleri — kanıt dizini (Z11)

Yönerge (Adım 14 ve Bölüm 7) en az bir gerçek deney ve `kanit/kirilma-deneyi.*` altında kanıt ister. Deneylerin kanıtları rollerin klasörlerinde. Bu dosya
hepsini tek yerden gösterir. Tablo: `rapor/z11-kirilma-tablosu.md`.

| # | Deney | Rol | Komut / betik | Kanıt |
|---|---|---|---|---|
| 1 | Nesne deposu kesintisi (`docker compose stop s3`) | A | `is/z11_kirilma_deney.py` | `kanit/z11-kirilma-deney.txt` |
| 2 | Yazma ortasında `SIGKILL` (Parquet ↔ Delta) | A | `is/z7_delta_deney.py` | `kanit/z7-delta-deney.txt` |
| 3–5 | Kafka kesintisi 20 s / 90 s (`docker compose stop kafka`), önce/sonra (k17a–f) | B | `is/olcum/b8_kesinti_deneyi.sh`, `b8_kesinti_analiz.py` | `kanit/b8/kesinti-k17*.txt`, `k17*-deney.log`, `hat-k17e/f.csv` |
| 6 | S3 dizin işaretleri (A1 yığını 12 s) | B | `is/olcum/b8_s3a_tani.py` | `kanit/b8/s3a-tani.txt` |
| 7–8 | Tepe yük: 1,85× ve 2,79× kart (k19a/b/e/f) | B | `is/olcum/b8_tepe_deneyi.sh`, `b8_tepe_ozet.py` | `kanit/b8/tepe-ozet.txt`, `tepe-k19f-a1.log` |
| — | Kafka kesintisinin canlı gösterimi (ekran kaydı, 82,7 s) | B | `is/gosterim/kayit_baslat.sh` | `kanit/b9/b9-ozet.txt`, `kanit/b9/cekim2/`; video: [Drive](https://drive.google.com/file/d/1wQflebdRRQzBjDbK6AbE0fs190VJ-zuY/view?usp=drivesdk) |
| 10 | MongoDB durdurma ve pano uç noktalarının toparlanması | C | `docker compose stop mongo` / `docker compose start mongo` | [MongoDB kesinti günlüğü](c_z11_mongo_deney.txt) |

## Rol A — Z11 S3 kesinti deneyi

Önkoşul: [README](../README.md) 0–2. adımlar ve Z4 compaction. Deneyi ayrı bir Docker kurulumunda yapın. S3 kesilince o depoyu kullanan tüm işler etkilenir. Üç faz boyunca Spark kapsayıcısı ayakta kalmalı. Hazırlık fazı deney tablosuna yazar.

```bash
docker compose exec -T spark spark-submit is/z11_kirilma_deney.py --faz hazirlik
docker compose stop s3
docker compose exec -T spark spark-submit is/z11_kirilma_deney.py --faz kesinti
docker compose start s3
docker compose ps s3
docker compose exec -T spark spark-submit is/z11_kirilma_deney.py --faz toparlanma
```

`toparlanma` fazını S3 `healthy` olduktan sonra çalıştırın. Kesinti fazı başarısız çıkarsa S3'ü yine başlatın. Başlatma ile `healthy` durumu arasındaki süreyi ayrıca ölçtüyseniz pozitif saniye değerini `--s3-toparlanma-sn` ile verin. Yeni çıktı terminale yazılır. [Arşivlenen sonuç](z11-kirilma-deney.txt) ve [A ölçüm CSV'si](olcum/A.csv) eski koşuyu saklar.
