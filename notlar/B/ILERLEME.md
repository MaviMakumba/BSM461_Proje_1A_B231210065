# B — İlerleme (Şablon 3 · IoT)

> **Şu an:** B5 — Delta'ya gerçek çıktı (2 Ara, C bekliyor) · B0–B4 bitti · Son güncelleme: 2026-11-28 gece
> Kapsam (Ş3): **Z8** akış hattı (10) · README + docker-compose (Z12'nin parçası) · canlı gösterim ·
> Z0 akış okları · Z11 ≥1 deney. (Z3 bu şablonda C'de.)
> Kararlar → [`B-karar-defteri.md`](B-karar-defteri.md) · Ölçümler → `kanit/olcum/B.csv`

| # | Bölüm | Çıktı | Hedef | Durum |
|---|---|---|---|---|
| B0 | Hazırlık | `rol-b` dalı, compose güncel, not dosyaları, README taslağı | 25 Kas | ✅ 28 Kas (README "Kitten farklarımız") |
| B1 | Kafka keşfi | 20 olay incelemesi; geç + tekrar olay örneği (→ C) | 25 Kas | ✅ 24 Kas (K-04) |
| B2 | Konu tasarımı | bölüm sayısı hesabı, anahtar, acks/idempotent ölçümü | 27 Kas | ✅ 24 Kas (K-05/06/07) |
| B3 | A1 — anomali | konsolda çalışan sorgu (5 s uyarı) | 29 Kas | ✅ 28 Kas (K-08, K-09a–e; enjeksiyon 40/40, en çok 3,67 s, 0 yanlış alarm) |
| B4 | A2 — susan sensör | konsolda çalışan sorgu | 30 Kas | ✅ 28 Kas (K-10; yarış 7/7, 4,6–5,1 s, 0 yanlış alarm) |
| B5 | Gerçek çıktı | Delta sink `akis_iot_a1/_a2` + checkpoint + tekrar ayıklama | **2 Ara** (C bekliyor) | ☐ |
| B6 | 🔴 Watermark deneyi | kart oranı ↔ `--gec-orani 0.3`; kaçırılan olay sayısı | 4 Ara | ☐ |
| B7 | Yeniden başlatma | kayıp / çift sayım sayıları → teslim garantisi | 5 Ara | ☐ |
| B8 | Kırılma (Z11) | Kafka durdurma ve/veya tepe yük; ağ kopması ↔ susma | 6 Ara | ☐ |
| B9 | Gösterim + README | 60–90 sn ekran kaydı; sıfırdan çalışan README; Z0 okları | 7 Ara | ☐ |
| B10 | Rapor | bölüm 8 (+3, 11 katkısı), YZ günlüğü, soru bankası | **8 Ara** | ☐ |

## ▶ Sonraki oturum buradan başlar (28 Kas gece sonu)
- **28 Kas gece: B4 KAPANDI (K-10).** A2 = her yığında `son_gorulme` tablosu + `sensorler.csv` yoklaması; son görülme ve "şimdi" **olay saatinden**;
  eşik 4 s. Canlı yarış `yaris1` (30 dk, iki yöntem aynı işte): tablo **7/7, 4,6–5,1 s, 0 yanlış alarm**; Spark durumlu 5/7, 7,3–8,2 s.
  Kod `is/akis/a2_susan.py` (`--mod tablo` varsayılan). Kanıt `kanit/b4/`, defter K-10 + "B4 bulguları", sunum §7.
- **B4'te bulunan iki önemli şey:** (1) **(sensor_id, olay_zamani) tekil değil** → K-12 tekrar ayıklama mesaj içeriğinin tamamıyla yapılmalı;
  (2) akışta susmalar ~5 dk ve 5 dk saat sınırında başlıyor; toplu veride susma yok (A'nın T2 veri kaybı = gürültü tabanı).
- **Geçici:** Spark konteynerine pandas 2.1.4 + pyarrow 15.0.2 elle kuruldu (yalnız `--mod durum` için). Konteyner yeniden yaratılınca gider; B için gerekmez.
- **Eren'in onayı bekleyen gerekçe cümleleri:** K-09e ve K-10 (defterde "asistan taslağı" diye işaretli).

### Sıradaki: B5 — gerçek çıktı (**2 Ara**, C bekliyor)
1. **Hazırlık:** `docker compose up -d` → `git pull` (main). A'nın `s3a://tablolar/iot_esik` Delta'sı var mı kontrol (PR #6'da geldi).
2. **K-11 çıkış kipi + sink:** `foreachBatch` + Delta **MERGE** (A1 zaten update kipinde).
   - `s3a://tablolar/akis_iot_a1`: 10 dk rapor penceresi başına satır — `pencere_bas, pencere_bit, anahtar, deger, esik_asildi` + `bolge` (K-16)
     + `olcum_sayisi, anomali_sayisi`. Anahtar (pencere_bas, anahtar).
   - `s3a://tablolar/akis_iot_a2`: sensör başına satır + `son_gorulme TIMESTAMP` + `bolge`; susma geçişleri (sustu/döndü). Anahtar = sensör.
   - A2'nin `son_gorulme` tablosu iş başlarken Delta'dan **geri okunacak** (yoksa yeniden başlatmada kaybolur → B7).
   - Bölümleme yok (`partitionBy` yok, K-11 notu). Checkpoint `s3a://islenmis/_checkpoint/iot/<is>`.
3. **K-12 tekrar ayıklama:** `dropDuplicates` + watermark; anahtar = **bütün alanlar** (B4: sensör+zaman tekil değil). Önce/sonra say
   (beklenen birebir tekrar ~%0,20). Karar için Eren'e alternatif sun (watermark süresi B6'ya bağlı → geçici 2 dk).
4. **A1 `--esik`** → `s3a://tablolar/iot_esik` (Delta, A'nınki); stub yalnız yedek.
5. **Bellek:** A1 + A2 aynı uygulamada mı ayrı mı? Spark tek işte ~3 GB, Docker 6,6 GB → ölç ve karar ver.
6. Doğrulama: DuckDB `delta_scan` ile tabloları oku (düz Parquet okuma yanlış, K-11 notu). C'ye şema + okuma biçimi gönder.
7. B5 sonu: defter K-11/K-12, sunum §, B.csv, PR rol-b → main + merge.

### Ekibe iletilecek (B4'ten, Eren gönderecek — 28 Kas ekip mesajına eklenebilir)
- **A:** Toplu veride kurgulanmış susma yok (boşluklar rastgelelikle birebir açıklanıyor, `kanit/b4/toplu-bosluk.txt`) → T2 "veri kaybı" oranı
  gürültü tabanı; raporda böyle yazılsın.
- **C:** `akis_iot_a2` B5'te gelecek: sensör başına `son_gorulme` + susma geçişleri. Akışta susmalar ~5 dk sürüyor (pano "ne zamandır susuyor" için).
  Tekrar ayıklamada (sensor_id, olay_zamani) anahtar olarak kullanılmasın (Z10 kirli veri tablosu için de geçerli): aynı ms'de farklı değerli ölçümler var.

### Geçmiş notlar
- 28 Kas: B3 kapandı (K-09d/e, `enj2` 40/40, en çok 3,67 s) → PR #7 merge (ba6c9a7). K-15 (`--son-gun 2026-11-23`), K-16 (`bolge`).
  C'nin PR #3–4'ü, A'nın PR #6'sı alındı. Spark tek işte ~3 GB → uzun koşularda belleğe dikkat.
- 25 Kas: B0–B3 main'e alındı (PR #2, merge 67d243d). Kural: her bölüm sonunda rol-b → main PR + merge.

## B0 alt adımları
- [x] Depo klonlandı, `rol-b` dalı açıldı
- [x] Hocanın 24 Kas kit güncellemesi (`KAFKA_LOG_DIRS`) compose'a alındı → K-01
- [x] Karar defteri + ilerleme dosyası + YZ günlüğü açıldı
- [x] Kit ayağa kalktı (24 Kas): `dogrula.py` çekirdek ✅, `dogrula_spark.py` ✅ (Parquet, Delta, Kafka); Kafka `log.dirs=/var/lib/kafka/data` doğrulandı
- [x] README'ye "kitten farklar" bölümü (K-01, K-02, K-15, port 8000) — 28 Kas
- [x] T1/T2 kesinleşti (A) → K-03 · [ ] A1/A2 ekibe önerildi, onay bekleniyor

## Ekibe iletilecekler
- **A, PR #6 (28 Kas, merge c96aeb2):** `iot_esik` (Delta) B'de bağımsız doğrulandı → 504/504, fark 0,0 (`esik_karsilastir.py`). `iot_t1` 2.352 satır,
  `iot_t2` 39 satır. PR yorumunda istenenler: Z2 kanıtlarını K-15 verisiyle yenile, `z2-esit-kayit-boyut.txt` UTF-16 → UTF-8, Delta'yı `delta_scan` ile oku.
  A'nın sorusu (T2 veri_kaybi tabanı ↔ A2) → cevaplandı, A kabul etti (kod değişmiyor): raporda T2–A2 kapsam/hız farkı tek cümle;
  T2'de sağlıklı grupların ~%0,1–0,5 bandı "gürültü tabanı" olarak yazılacak. A2 eşiği B4'te (K-10) akış verisinden ölçülecek.
  **B5'te:** A1 `--esik` artık `s3a://tablolar/iot_esik` (Delta) okuyacak; stub yalnız yedek.
- **A'nın cevabı (28 Kas):** 23 Kas üretimi (6.030, C ile aynı). K-15'e geçip Z2'yi yeniden ölçecek; `iot_t1`, `iot_t2`, `iot_esik`
  hedefi **30 Kas**; 1 Ara'ya kadar gelmezse B yazar (A kabul). K-09a'yı onayladı. Ona şema + dss formülü + `is/akis/esik_karsilastir.py` gönderildi.
  ⚠ B5 notu: A1 şu an eşiği Parquet okuyor; A'nınki Delta → `--esik` okuma biçimi Delta'ya çevrilecek.
- **28 Kas ekip mesajı (gönderilecek):**
  - Herkese K-15 (veri `--son-gun 2026-11-23` ile yeniden üretilecek; kontrol: üretici "6.050 tekrar" yazmalı).
  - C'ye istekler: `delta_scan`, `ORDER BY`, `bolge` geliyor/`model` sende, anomali adı, hata günlüğü, p99 sabit yazı.
  - A'ya sorular: veri günü, `iot_esik` tarihi (1 Ara'ya kadar gelmezse B yazar), T2 tanımı.
- **A:** PR #1 merge edildi. Notlar: (1) Parquet "temizleme sonrası" ölçülmüş, JSON ham → satır sayısı farklı,
  oran böyle savunulamaz; (2) 112 dosya, ort. ~0,40 MB → küçük dosya (Z4 malzemesi); (3) `makine` sütununa
  donanım yazılmalı (hostname değil); (4) CSV BOM'lu ve tırnaklı.
- **C:** (Ekip kararı 24 Kas: C main'e doğrudan push edebilir, onay gerekmez.) S3 healthcheck `localhost→s3`
  değişikliğinin nedeni? (README'ye yazılacak)
- **A:** A1/A2'deki "anomali" tanımını T2 ile ortak yapalım (K-03).
- **Herkes:** main'i çekip `docker compose up -d` (Kafka konteyneri yeniden yaratılır; mevcut konular silinir — zaten kalıcı değildi).
- **C (veri sözlüğü için hazır):** geç olay, tekrar ve kirli kayıt örnekleri → `kanit/b1/ilk-20-mesaj.txt`,
  `kanit/b1/kafka-kesif-ozet.txt`. Alan listesi ve tipleri de orada. Olay kimliği alanı yok.
- **A (B3'ten):** (1) eşik tablosunu `s3a://tablolar/iot_esik` olarak yazsın: (bolge, saat, olcu, medyan, dss), 504 satır, K-09a —
  o gelene kadar akış `s3://islenmis/_stub/iot_esik.parquet` stub'ını okuyor (`is/akis/esik_stub.py`). (2) T2 için: TX-200 diğer
  modellerden ~4 kat fazla anomali; arıza günde bir kez 10 sensörde ortak atak (`kanit/b3/ariza-zamani.txt`).
- **C (B3'ten):** kirli veri sayıları — 6.050 tekrar; eksik: sensor_id 1215, bolge 1225, sicaklik 1184, nem 1231, titresim 1199.
  K-02 düzeltmesi: SeaweedFS IPv4 dinliyor, `localhost` IPv6'ya çözülüyor (127.0.0.1 çalışıyor). A1 satırında 5 ortak sütuna ek
  `olcum_sayisi`, `anomali_sayisi` olacak.
