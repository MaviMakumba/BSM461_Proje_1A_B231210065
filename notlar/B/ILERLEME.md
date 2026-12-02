# B — İlerleme (Şablon 3 · IoT)

> **Şu an:** B6 — önce K-10b (A2 ≤ 5 s), sonra watermark deneyi (4 Ara) · B0–B5 bitti · Son güncelleme: 2026-11-30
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
| B6 | 🔴 Watermark deneyi | **önce K-10b** (A2 tavanı ≤ 5 s) · kart oranı ↔ `--gec-orani 0.3`; kaçırılan olay sayısı | 4 Ara | ☐ |
| B7 | Yeniden başlatma | kayıp / çift sayım sayıları → teslim garantisi | 5 Ara | ☐ |
| B8 | Kırılma (Z11) | Kafka durdurma ve/veya tepe yük; ağ kopması ↔ susma | 6 Ara | ☐ |
| B9 | Gösterim + README | 60–90 sn ekran kaydı; sıfırdan çalışan README; Z0 okları | 7 Ara | ☐ |
| B10 | Rapor | bölüm 8 (+3, 11 katkısı), YZ günlüğü, soru bankası | **8 Ara** | ☐ |

## ▶ Sonraki oturum buradan başlar (30 Kas sonu)
- **30 Kas: B5 KAPANDI.** A1 ve A2 Delta'ya yazıyor (`akis_iot_a1`, `akis_iot_a2`), kalıcı S3 checkpoint, tekrar ayıklama. README'de
  "Akış hattımız" bölümü (çalıştırma, tablo şemaları, `delta_scan`, checkpoint sıfırlama). Kanıt `kanit/b5/`, defter K-11a/b/c/d + K-12 +
  "Düzeltme (30 Kas)", sunum §16.
  - **K-11b** A1 satırı = 10 dk toplamı (`deger`) + en kötü dakika (`en_kotu_dk_*`); iki sorgu, bir tablo, kilit. (en kötü dakika tek başına
    sağlam satırların %24'ünde %1 üstü gösteriyordu)
  - **K-11c** A2 = sensör başına 1 satır (200), aynı tablo hafıza: başlarken geri okunuyor (duman testinde 200/200).
  - **K-11a** hızlı yol (uyarı 2 s) / kayıt yolu (tablo 30 s). Her yığında yazmak yığını 1,2 → 17 s yapıyordu.
  - **K-12** tekrar = `xxhash64(value)` + `olay_zamani`; kalan = üretici sayısı (birebir). (sensor, zaman) %11 gerçek ölçüm atardı.
  - **K-11d** A1 ve A2 ayrı uygulama; birlikte Spark 4,33 GiB, kit 5,61 / 6,62 GiB. (öneri uygulandı — Eren'e açıkça teyit ettir)
  - **dog1 doğrulaması** (A1 + A2 birlikte, tabloya yazarken): A1 20/20, en çok 3,56 s; A2 5/5; yanlış alarm 0.
  - **Son kontrol** (varsayılan ayarlar, `is/olcum/b5_son_kontrol.sh`, `kanit/b5/son-kontrol.txt`): gerçek tablolar şemalarıyla kuruldu, S3 checkpoint
    yazıldı; A1 350.226 ölçüm (üretici 350.362, fark %0,04 = sensörsüz/kirli), A2 200 satır.
- **Onay bekleyen gerekçe:** K-11a (defterde "taslak — onay bekleniyor"). K-11b, K-11c, K-12 onaylandı (Eren, 30 Kas).
- **Açık bulgu → B6'nın İLK işi (K-10b):** `dog1`'de A2 bir susmayı **6,3 s**'de yakaladı (B4'te en çok 5,1). Kök neden ayrıştırıldı: işleme
  payı değişmedi (~1,1 s), fark 2 s'lik yığın sınırı; K-10 tavanı ~7 s. Dene: A2 `--trigger 1` ve/veya `--esik-s 3` → aynı yöntem
  (`b5_dogrulama_deneyi.sh` benzeri, `b4_a2_analiz.py`), hedef tavan ≤ 5 s, yanlış alarm 0. Sonra K-10'u güncelle, sunum §7.5 ⚠ notunu kapat.
- **B7'de (güvenlik incelemesi bulgusu, 30 Kas):** A2 geri okumasını sağlamlaştır — `sensorler.csv`'de olmayan anahtarları ve duvar saatinden
  ileri zamanları yok say (yoksa "şimdi" ileri kayar → toplu yanlış alarm); konu sıfırlanınca `akis_iot_a2`'yi de temizle (`--sil-checkpoint`
  şu an yalnız checkpoint'i siliyor). İkinci bulgu (`xxhash64` kasıtlı çakışma) kabul edildi: Kafka'ya yazma yetkisi gerektirir; gerekirse `sha2`.
- **İleride (B8/B9):** küçük dosya — A1 tablosunda 25 dk'da 699 dosya (ort. 6 KB) → periyodik `OPTIMIZE` + `VACUUM` (Z4 ile bağla).
  A2 çökerse tablo ≤ 30 s eski (B7'de ölç). Bellek payı ~1 GiB (B8 tepe yükte ilk sınır olabilir).
- **Deney tabloları** S3'te duruyor (`_k11a_*`, `_dog_*`, `_tani_*`); gerçek tablolarla karışmaz, istenirse `b5_s3_klasor.py sil` ile silinir.

### Sıradaki: B6 — (1) K-10b, (2) watermark deneyi (**4 Ara**)
1. K-10b (yukarıda). 2. K-13: watermark süresi ↔ kart geç oranı (`--gec-orani 0.3`) → kaçırılan olay sayısı. Watermark şu an 2 dk (A1 pencereleri
   + K-12 ayıklama durumu aynı watermark'ı kullanıyor → süre büyürse ayıklama belleği de büyür: ölç).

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

### Ekip mesajı — 2 Ara (TASLAK; oturum sonunda bugünkü işlerle birleştirilip gönderilecek)
**C'ye (PR #10 incelemesi)**
- K-15 sayıları birebir tuttu (6.050 tekrar, 2.987.912 temiz); `delta_scan` + `esik_asildi` kullanımı doğru; 28 Kas'ın 4 isteği kapandı.
- `kanit/c_pano.png`'deki A1/A2 satırları Z6 örnek verisi (`z6_mongo_yukle_olcum.py:93`): A2'de 10 sensör, hepsi 0 sn, tarih 23 Kas;
  A1 pencere sonları küsuratlı (bizimkiler tam 10 dk). README "Akış hattımız" ile A1+A2'yi çalıştırıp görüntüyü yeniden al. Delta tablosu
  yoksa pano sessizce örneğe düşüyor → uyarı ya da "örnek veri" etiketi.
- `INSTALL delta` ilk çalışmada internetten iniyor → imaja önceden kur (10 Ara sıfırdan kurulum / gösterim ağsız olabilir).
- Oran sütununa "%" ekle. `c_z10_temizleme_ozeti.txt` altındaki Türkçe karakterler bozuk.
- Rapor: ORTAK.md §7'ye göre herkes `rapor/bolum-XX.md` yazar, **birleştiren C** → iskeleti (bölüm listesi + biçim) C açsın; B: 6 ve 8.

### Geçmiş notlar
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
