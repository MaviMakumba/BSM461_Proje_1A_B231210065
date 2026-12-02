# B — İlerleme (Şablon 3 · IoT)

> **Şu an:** B6 bitti (K-10b 2 Ara, K-13 3 Ara) · sıradaki B7 (5 Ara) · B0–B6 bitti · Son güncelleme: 2026-12-03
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
| B5 | Gerçek çıktı | Delta sink `akis_iot_a1/_a2` + checkpoint + tekrar ayıklama | **2 Ara** (C bekliyor) | ✅ 30 Kas (K-11a/b/c/d, K-12; dog1: A1 20/20 ≤ 3,56 s, A2 5/5, 0 yanlış alarm) |
| B6 | 🔴 Watermark deneyi | **önce K-10b** (A2 tavanı ≤ 5 s) · kart oranı ↔ `--gec-orani 0.3`; kaçırılan olay sayısı | 4 Ara | ✅ 3 Ara — K-10b (T 1 s / E 3 s → 4,2–4,4 s, 0 yanlış alarm) · K-13 (W 2,5 dk → geç oranı %30'da kayıp 0) |
| B7 | Yeniden başlatma | kayıp / çift sayım sayıları → teslim garantisi | 5 Ara | ☐ |
| B8 | Kırılma (Z11) | Kafka durdurma ve/veya tepe yük; ağ kopması ↔ susma | 6 Ara | ☐ |
| B9 | Gösterim + README | 60–90 sn ekran kaydı; sıfırdan çalışan README; Z0 okları | 7 Ara | ☐ |
| B10 | Rapor | bölüm 8 (+3, 11 katkısı), YZ günlüğü, soru bankası | **8 Ara** | ☐ |

## ▶ Sonraki oturum buradan başlar (3 Ara sonu)
- **2–3 Ara: B6 KAPANDI.** İki karar, ikisi de ölçümle; kanıt `kanit/b6/`, defter K-10b + K-13 + "Düzeltme (2 Ara)", sunum §7.6 ve §8.
  - **K-10b** A2 eşik 3 s, yoklama 1 s (Eren). Koşu ortası susmalar 4,2–4,4 s (k10b1), yanlış alarm 0. Bedeli: A1'in 2 s'yi aşan yığınları
    %0,3 → %9 (uyarılar yine ≤ 3,51 s); Spark 4,46 GiB. B4'teki "4 s bedava" bulgusu yapaydı (tek fazlı benzetim) → düzeltildi.
  - **K-13** watermark 2,5 dk (Eren). Aynı 15 dk kayıt (geç oranı 0,3) 7 W ile yeniden oynatıldı (`a1_anomali.py --oynat-hiz`): 2 dk'da uyarı
    yolu %0,265 kayıp (sınırda pay yok), 2,5 dk'da iki yolda 0. Durum belleği 60 / 74 MB. Update kipinde W uyarıyı geciktirmiyor.
  - Not: k13a koşusu bellek azlığında Claude Code tarafından durduruldu; kalan analiz + 2,5 dk oynatmaları elle tamamlandı (log'da yazılı).
    Bilgisayarda boş bellek ~0,5 GB'a düşüyor → uzun deneylerden önce tarayıcı vb. kapat.
- **Onay bekleyen gerekçe:** K-11a (defterde "taslak — onay bekleniyor"). K-10b ve K-13 gerekçeleri Eren'in onayıyla yazıldı.
- **B7'de (güvenlik incelemesi bulgusu, 30 Kas):** A2 geri okumasını sağlamlaştır — `sensorler.csv`'de olmayan anahtarları ve duvar saatinden
  ileri zamanları yok say (yoksa "şimdi" ileri kayar → toplu yanlış alarm); konu sıfırlanınca `akis_iot_a2`'yi de temizle (`--sil-checkpoint`
  şu an yalnız checkpoint'i siliyor). İkinci bulgu (`xxhash64` kasıtlı çakışma) kabul edildi: Kafka'ya yazma yetkisi gerektirir; gerekirse `sha2`.
- **İleride (B8/B9):** küçük dosya — A1 tablosunda 25 dk'da 699 dosya (ort. 6 KB) → periyodik `OPTIMIZE` + `VACUUM` (Z4 ile bağla).
  A2 çökerse tablo ≤ 30 s eski (B7'de ölç). B8 tepe yükte ilk izlenecek: A1'in 2 s'yi aşan yığınları (%9, K-10b) ve bellek (~1 GiB pay).
- **Deney tabloları** S3'te duruyor (`_k11a_*`, `_dog_*`, `_k13_*`, `_tani_*`); gerçek tablolarla karışmaz, istenirse `b5_s3_klasor.py sil` ile silinir.

### Sıradaki: B7 — yeniden başlatma ve teslim garantisi (K-14, **5 Ara**)
1. A1/A2'yi koşu ortasında öldür → yeniden başlat (aynı S3 checkpoint) → kayıp / çift sayım (tablo toplamı ↔ üretici; K-12 ayıklaması +
   MERGE idempotent mi?). 2. A2 tablosunun çökme sonrası tazeliği. 3. Yukarıdaki güvenlik sağlamlaştırması.

### Ekip mesajı — 30 Kas (gönderildi)
**Herkese**
- main'i çekin. B5 bitti: akış sonuçları Delta'da (`s3a://tablolar/akis_iot_a1`, `akis_iot_a2`). Nasıl çalıştırılır → README "Akış hattımız".
- K-15: toplu veriyi `--son-gun 2026-11-23` ile üretin (komut README'de); kontrol: üretici "6.050 tekrar" yazmalı. Yoksa sayılarımız tutmaz.

**C'ye**
- Tablolar hazır. Şema README'deki tabloda. Okurken **`delta_scan`** kullan: `servis/pano_api.py:29`'daki `read_parquet('…/*.parquet')` MERGE'li
  tabloda eski sürüm dosyalarını da okuyor (ölçtük: 200 ↔ 100 satır) → panoda aynı sensör birden çok kez görünür.
- **Alarm için `esik_asildi`'yi kullan**, `deger`'i değil. A1'de `deger` = 10 dk sıçrama oranı; alarm 1 dk pencerede (oran > %1 ve ≥ 15 sıçrama)
  çıkıyor, nedeni `en_kotu_dk_oran` sütununda. A2'de `deger` = kaç saniyedir susuyor, `esik_asildi` = şu an susuyor; 200 satır, sensör başına 1.
- Tablolar 30 s'de bir güncelleniyor → pano en çok ~50 s geriden gelir (uyarı 2 s'de konsolda; ayrımın nedeni ölçüldü, K-11a).
- `bolge` sütunu var; `model` sende (K-16).
- Tekrar ayıklamada `(sensor_id, olay_zamani)` anahtar olmasın (Z10 için de): 1,17 M mesajda 128.146 gerçek ölçümü (%11) atıyor. Bizde ham
  mesajın özeti kullanılıyor; birebir tekrar %0,20.
- 28 Kas notlarından hâlâ açık olanlar: `ORDER BY`, anomali adı, hata günlüğü, p99 sabit yazı (28 Kas PR incelemesindeki istekler).

**A'ya**
- `iot_esik` B'de bağımsız doğrulandı (504/504, fark 0) ve A1 artık doğrudan onu okuyor (stub yalnız yedek). `rol-a`'daki 28 Kas commit'leri
  (iot_esik, iot_t1, iot_t2) için PR açar mısın? K-15 verisiyle mi üretildi?
- Toplu veride kurgulanmış susma yok (`kanit/b4/toplu-bosluk.txt`) → T2 "veri kaybı" oranı gürültü tabanı; raporda böyle yazılsın.

### Ekip mesajı — 3 Ara (gönderilecek; 2 Ara taslağı + B6 sonuçları)
**Herkese**
- B6 bitti (main'e PR ile geliyor). Tablo şemaları değişmedi.
  - **Susan sensör (A2):** artık 3 s sessizlikte alarm, 1 s'de bir yoklama → koşu ortasındaki susmalar 4,2–4,4 s'de yakalanıyor (kart 5 s;
    eski ayarda tavan ~7 s idi). Yanlış alarm 0.
  - **Watermark 2,5 dk:** aynı 15 dk'lık kaydı farklı watermark'larla yeniden oynattık. Geç oranı kartın iki katıyken (%30) 1,75 M ölçümde kayıp 0;
    2 dk'da %0,27 (kart sınırı %0,1). Geç ölçümler tabloya en çok ~30 s sonra yansır.

**C'ye (PR #10 incelemesi)**
- K-15 sayıları birebir tuttu (6.050 tekrar, 2.987.912 temiz); `delta_scan` + `esik_asildi` kullanımı doğru; 28 Kas'ın 4 isteği kapandı. Eline sağlık.
- `kanit/c_pano.png`'deki A1/A2 satırları Z6 örnek verisi (`z6_mongo_yukle_olcum.py:93`): A2'de 10 sensör, hepsi 0 sn, tarih 23 Kas;
  A1 pencere sonları küsuratlı (bizimkiler tam 10 dk). README "Akış hattımız" ile A1+A2'yi çalıştırıp görüntüyü yeniden al. Delta tablosu
  yoksa pano sessizce örneğe düşüyor → uyarı ya da "örnek veri" etiketi.
- `INSTALL delta` ilk çalışmada internetten iniyor → imaja önceden kur (10 Ara sıfırdan kurulum / gösterim ağsız olabilir).
- Oran sütununa "%" ekle. `c_z10_temizleme_ozeti.txt` altındaki Türkçe karakterler bozuk.
- Panoda/raporda A2 için "4 s" yazan bir yer varsa 3 s yap (A2 `deger` = kaç saniyedir susuyor, değişmedi).
- Rapor: ORTAK.md §7'ye göre herkes `rapor/bolum-XX.md` yazar, **birleştiren C** → iskeleti (bölüm listesi + biçim) sen açar mısın? Ben 6 ve 8'i
  yazacağım; watermark ve A2 sayıları hazır (`notlar/B/B-karar-defteri.md` K-10b, K-13).

### Geçmiş notlar
- 3 Ara: B6 kapandı (K-10b, K-13). 2 Ara taslağı B6 sonuçlarıyla birleştirildi (yukarıda).
- 30 Kas: ekip mesajı gönderildi (C, PR #10'da uyguladı).
- 30 Kas: B5 kapandı (bu oturum). Ekip mesajı yukarıda.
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
