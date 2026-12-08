# Bu sistem nerede kırılır? (Z11 — ortak tablo)

> **Durum (7 Ara, taslak):** B derledi; ORTAK §10.3'e göre C derler ve tablo birlikte gözden geçirilir. A'nın satırları bölüm 7'den,
> B'ninkiler bölüm 8.3'ten birebir alındı. **C'nin deneyi eklendi (satır 10)** (yönerge: her rol ≥ 1 deney). Yönergedeki rapor sırasında
> bu bölüm **11. başlık**. Kanıt dizini: `kanit/kirilma-deneyi.md`.

Yönergenin Z11 tablosu: kırılma noktası · tetikleyen ne · belirtisi (neye bakınca görürsünüz) · ne yaparsınız. Son sütun
denenip denenmediğini ve kanıtı gösterir.

**Tablo 11.1 — Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? | Denendi mi · kanıt |
|---|---|---|---|---|---|
| 1 | Nesne deposu (tek SeaweedFS) | `docker compose stop s3` | Delta okuma 22,460 s, yazma 14,868 s sonra `UnknownHostException: s3` (Docker DNS kaydını kaldırıyor); yarım kayıt yok. `start` sonrası 11,06 s'de `healthy`, `v0` eksiksiz okundu, `v1` yazıldı | çoğaltılmış nesne deposu (≥ 3 kopya); istemcide yeniden deneme | ✓ A · `kanit/z11-kirilma-deney.txt` |
| 2 | Yazma ortasında süreç ölmesi | 3.000.000 satırlık `overwrite` sırasında `SIGKILL` | **Parquet:** `_SUCCESS` yok, eski veri silinmiş, 149.997 satır kalmış → 2.850.003 satır **hata vermeden** eksik okunur. **Delta:** yeni sürüm onaylanmadığı için tablo `v0` (3.000.000 satır) | tabloları Delta ile yaz (atomik commit) | ✓ A · `kanit/z7-delta-deney.txt` |
| 3 | Üreticinin yerel kuyruğu | Kafka ≥ ~50 s yok (`docker compose stop kafka`, 90 s) | kitin üreticisi 53,5. s'de `BufferError: Queue full` ile çöktü, kuyruktaki 100.000 mesaj kayboldu | geri basınç + 500.000 mesaj kuyruk + teslim raporu → 90 s kesintide kayıp **0** | ✓ B · `kanit/b8/kesinti-k17c.txt`, `kesinti-k17f.txt` |
| 4 | Spark'ın Kafka kaynağı | Kafka ~68 s yok | A2 67,7 s, A1 68,7 s'de düştü (`No resolvable bootstrap urls`); Kafka dönünce **kendiliğinden kalkmadılar** | sorgu içi yeniden başlatma (`is/akis/surekli.py`): aynı checkpoint'ten 5,1 s'de döndü, kayıp 0 | ✓ B · `kanit/b8/k17c-deney.log`, `k17f-deney.log` |
| 5 | A2'nin hat görünürlüğü | Kafka yok | 200 sensör sessiz ama **hiç alarm yok** (A2 "şimdi"yi veriden alıyor, veri gelmeyince saat durur) | duvar saatiyle tek "⛔ veri hattı sessiz" uyarısı (10 s eşik) | ✓ B · `kanit/b8/hat-k17e.csv`, `hat-k17f.csv`; ekran kaydı `kanit/b9/` |
| 6 | S3 dizin işaretleri | checkpoint S3'te, 8 paralel yazma | A1 yığını 12 s (kart 5 s) | `fs.s3a.directory.marker.retention=keep` → 0,95 s | ✓ B · `kanit/b8/s3a-tani.txt` |
| 7 | A1 uyarı süresi (tepe yük) | ~1,85 × kart (iki üretici, 3.697 olay/s) | en çok 5,74 s; 20 atağın 10'u 5 s'yi aştı | uyarı yolunda tekrar ayıklama yok (K-19) → 3.695 olay/s'de 20/20 ≤ 4,30 s | ✓ B · `kanit/b8/tepe-ozet.txt` |
| 8 | A1 sürücü belleği | ~2,79 × kart (5.575 olay/s) | 14,7 dk sonra `OutOfMemoryError`, A1 kapandı, 2. atak 0/10; A2 5/5 | (öneri, ölçülmedi) 2 GB sürücü ya da RocksDB durum deposu | ✓ B · `kanit/b8/tepe-k19f-a1.log` |
| 9 | Tek Kafka düğümü (genel) | düğüm ölür | 3 ve 4 numaralı belirtiler; üretimde konu ve okuma konumları da gider (RF 1) | 3 düğüm, RF 3, `min.insync.replicas=2` | kısmen (3, 4 denendi; düğüm kaybı kitte denenemez) |
| 10 | Servis deposu (tek MongoDB) | Pano açıkken `docker compose stop mongo` | sayfa (`GET /`) 0,018 s'de HTTP 200 dönüyor, ama `/api/ozet` ve `/api/anomaliler` istemcinin 25 s beklemesinde yanıt vermedi (PyMongo'nun sunucu seçim zaman aşımı varsayılan 30 s, belgeden; pano veri alamıyor). `start mongo` sonrası 4,2 s içinde 200 sensör yeniden okundu, API kendiliğinden toparlandı | 3 üyeli MongoDB replica set + API katmanında `serverSelectionTimeoutMS=2000` ve son başarılı yanıt önbelleği | ✓ C · `kanit/c_z11_mongo_deney.txt` |

**Okuma notu:** 3–5 aynı tetikleyicinin (Kafka kesintisi) üç ayrı katmandaki sonucudur. Kesinti süresi büyüdükçe kırılma sırası
53,5 s (üretici) → 67,7 / 68,7 s (Spark sorguları) idi; düzeltmelerden sonra 90 s kesintide kayıp 0.

**"Hiçbir yerde kırılmaz" demiyoruz:** düzeltilmemiş iki kırılma var: 8 (A1 belleği, kartın ~2,8 katında) ve 9 (tek düğüm: kitte çözülemez).

