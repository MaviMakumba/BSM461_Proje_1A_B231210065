# B — İlerleme (Şablon 3 · IoT)

> **Şu an:** B9 ✅ (ekran kaydı, README sıfırdan denendi, Z0/Z11/Özet/Katkı taslakları main'de) · sırada B10 sunum · Son güncelleme: 2026-12-08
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
| B7 | Yeniden başlatma | kayıp / çift sayım sayıları → teslim garantisi | 5 Ara | ✅ 4 Ara — K-14 (3 × kill -9: MERGE kayıp 0 / çift 0; korumasız append +200 satır; A2 yanlış alarm 0; A1 uyarı geri okuma) |
| B8 | Kırılma (Z11) | Kafka durdurma ve/veya tepe yük; ağ kopması ↔ susma | 6 Ara | ✅ 4 Ara — K-17 (90 s kesinti: önce ~100.000 kayıp + sorgular düştü → sonra kayıp 0) · K-18 (S3A 12 s → 0,95 s) · K-19 (~1,85× kartta A1 uyarısı 5 s'yi aştı → uyarı yolunda ayıklama yok → 20/20 ≤ 4,30 s) |
| B9 | Gösterim + README | 60–90 sn ekran kaydı; sıfırdan çalışan README; Z0 okları | 7 Ara | ✅ 8 Ara — ekran kaydı (82,7 s; Drive) · README sıfırdan denendi (`kanit/b9/sifirdan-deneme.txt`; imaj etiketi `:3` düzeltmesi) · Z0 garanti tablosu (`rapor/z0-mimari.md`) |
| B10 | Rapor | bölüm 8 (+3, 11 katkısı), YZ günlüğü, soru bankası | **8 Ara** | ☐ |

## ▶ Sonraki oturum buradan başlar (8 Ara gece, B9 bitti · sırada B10 sunum)
- **Sıradaki iş: sunum — B'nin bölümü** (B'nin 3,5–5 dk'sı: akış hattı, watermark kararı, kırılma; 5–7 dk canlı gösterim ya da video).
  Malzeme: `notlar/B/SUNUM-NOTLARI.md` (§11.0 video saniye tablosu, hoca soruları), gösterim rehberi artifact
  https://claude.ai/artifact/HSERBAxThDdm25cUv2HpVv, video Drive (README'de bağlantı), Z0 şeması ilk slayt (C anlatır).
- **8 Ara yapılanlar:** PR #19 (Z0, Z11 ortak tablo, Özet+Katkı, `rapor/RAPOR-DUZENI.md` = yönergenin 13 başlığı ↔ `bolum-*.md`,
  `kanit/kirilma-deneyi.md`) ve PR #21 (README "Sıfırdan çalıştırma" + deneme kanıtı, `araclar` imajı `:3`) main'de. A onayladı
  (Z0 ok 5–6, katkı ☑, özet notları uygulandı); Eren katkıyı onayladı ☑.
- **Ekipte açık (B'nin değil, takip et):** C — KVKK notu, 2 grafik, Z11 deneyi (tablo satır 10), veri sözlüğü eki, Z0 ok 7–8 onayı,
  katkı ☑ + öğrenci no, `z10_temizle.py`'ın %81,2 bölümünü üretmemesi, PDF'i `RAPOR-DUZENI.md` sırasıyla derleme, 10 Ara README denemesi.
  Teslim: 11 Ara 23.59 — `git tag teslim` + commit kimliği kapağa, rapor PDF + sunum PDF SABIS'e.
- **Tuzak:** Main'i çeken herkeste `docker compose up -d` araçlar imajını bir kez yeniden derler (internet, birkaç dk).

## Önceki oturum (7 Ara gece, B9 ekran kaydı bitti)
- **Ekran kaydı alındı (7 Ara, 21:04 UTC, çekim 2):** `kanit/b9/b9-gosterim-kaydi.mp4` (82,7 s; git dışı → **Eren ekibin Drive'ına
  yükleyecek**, bağlantı README'ye). Metin kanıtı `kanit/b9/cekim1/`, `cekim2/`, özet `kanit/b9/b9-ozet.txt` (`is/olcum/b9_ozet.py`).
  Sonuçlar rehberde (`is/gosterim/KAYIT-REHBERI.md` üstü), sunum notları §11.0'da, B.csv'de (5 satır, tek koşu).
- Kayıt otomatik: `bash is/gosterim/kayit_baslat.sh` (Windows Terminal'de 4 bölme + ffmpeg). **Tuzak:** bölmeler kendiliğinden kapanınca
  Windows Terminal çöktü ve Claude Code oturumunu da götürdü (7 Ara 23:45 yerel) → bölmeler artık hiç kapanmaz, pencere elle kapatılır.
- **Sıradaki (B9 kalanı + B10):** README'yi sıfırdan deneme · Z0'da B'nin okları ("Kaynak → Kuyruk → Akış işleme → Servis") ORTAK
  toplantıda · rapor bölümleri 8 Ara 23.59 · PR #18 (rol-b) açık → Eren birleştirir.
- **7 Ara:** A'nın PR #17'si (bolum-05/07) main'de (birleştiren alihalitornek); B'nin dosyalarına dokunmuyor, sayılar çelişmiyor. main → rol-b birleştirildi.
- **Rapor:** `bolum-09.md`'ye B'nin 4 kısıtı (A1 1 GB heap, uyarı yolunda ayıklama yok, tek üretici 1.896/s, A1 kapsamı) ve
  `bolum-10.md` kanıt listesine `b1`, `b2`, `b8` eklendi (sayılar §8.3'ten). PR açılacak/açıldı → Eren birleştirir.
- **B9 ekran kaydı rehberi:** `is/gosterim/KAYIT-REHBERI.md` (adım adım; prova henüz yok). **Tuzak:** A1 aynı sensöre 10 dk'lık rapor
  penceresinde bir kez uyarır → prova ile kayıt arasında bir sonraki :x0 sınırını bekle.
- **Sıradaki:** (1) Docker'ı aç → gösterim provası (Claude arka planda koşturabilir, gerçek süreleri §11 ve rehbere yazar) →
  (2) Eren rehberle kaydı alır → `kanit/b9/` metin çıktıları, video Drive'a → (3) §11 "prova edildi", B.csv tek koşu satırı.
  Ekip duyurusu (K-18/K-19/üretici) gönderildi mi Eren'e sorulacak.

## Önceki oturum (4 Ara gece, B8 bitti · B9/B10 sırada)
- **B8 BİTTİ (4 Ara):** K-17 (Kafka kesintisi), K-18 (S3A), **K-19 (tepe yük)**, K-13 kart oranı (`k13b`). Hepsi defterde, sunumda (§10.1–10.3, §8), B.csv'de.
  - K-19: ~1,85× kartta A1 uyarısı 5 s'yi aştı (10/20, 5,74 s) → **KARAR (Eren): uyarı yolunda tekrar ayıklama yok** (canlı varsayılan;
    `--uyari-tekrar ayni` eskisi; yeniden oynatmada `ayni`) → 20/20 ≤ 4,30 s. ~2,8× kartta (`k19f`) A1'in 1 GB sürücü heap'i doldu, A1 kapandı
    (ikinci kırılma; çözümü — 2 GB / RocksDB — ölçülmedi, raporda öneri).
  - K-13 kart oranı %15: W 2 dk uyarı yolu %0,003, 2,5 dk %0 (eski "~%0,13" tahmini yanlıştı).
  - Uyarı yolunun ayıklamasız sorgusu ayrı checkpoint kullanır: `…/a1-oran-hamuyari` (eski plan durumuyla karışmasın).
- **Rapor (C'nin iskeletine göre, 4 Ara gece):** `rapor/bolum-06.md` (Z8 akış hattı: kart, konu, A1, A2, yazma/ayıklama) ve
  `rapor/bolum-08.md` (watermark, teslim garantisi, **§8.3 Z11 kırılma: Kafka kesintisi, S3A, tepe yük + kırılma tablosu**, özet) dolu.
  Eski taslak `rol-b-bolum-8.md` kaldırıldı. §8.3'ün sayıları B.csv'ye karşı denetlendi (6 eksik satır kanıttan eklendi).
  Eksik: Bölüm 3'e (C'nin) B'nin katkısı gerekiyor mu ekiple konuş; bolum-05/07 A'nın.
- **Sıradaki (öncelik sırasıyla):**
  1. **PR #16 main'e birleşti** (4 Ara 18:13 UTC; C'nin #15'i önce rol-b'ye birleştirildi, çakışma yok). Şimdi
     ekibe K-18 (`spark-defaults.conf`) + K-19 (A1 yeni checkpoint) + `uretici.py` (geri basınç) duyurusu (taslak PR açıklamasında).
  2. Canlı gösterim provası (`is/gosterim/`, sunum §11 — henüz prova edilmedi; A1'in yeni checkpoint'i ilk açılışta konuyu baştan okur).
  3. Rapor bölüm 11 katkısı (Z11 tablosu: Kafka kesintisi, S3A, tepe yük) + bölüm 3 katkısı → 8 Ara.
  4. Küçük ölçümler (isteğe bağlı): 500.000 kuyruğun gerçek belleği/süresi (şu an hesap), CreateTime'da kesinti görünürlüğü (belgeden), acks=0 tekrarı (tek koşu).
  5. B9 ekran kaydı (Eren kaydeder), README'ye K-19 satırı.
- **Uzun koşu dersi (4 Ara):** Claude Code bellek azlığında arka plan kabuğunu öldürüyor, bir kez de Docker Desktop kapandı. Uzun koşular
  `is/olcum/b8_zincir.sh` gibi ayrı Windows sürecinde (Start-Process ile Git Bash) ve her koşudan önce sağlık denetimiyle koşulmalı.

## Önceki oturum (4 Ara, B8 ortası)
- **4 Ara: B8 / K-17 Kafka kesintisi ÖLÇÜLDÜ** (defter K-17, sunum §10.1, kanıt `kanit/b8/`). Koşular: `k17a` (20 s, S3A sorunu altında; A1
  süreleri geçersiz), `k17b` (20 s), `k17c` (90 s), `k17d` (20 s, acks=0) = kitin üreticisi · `k17e` (20 s), `k17f` (90 s) = düzeltilmiş.
  - Önce: 20 s kayıp 0 · 90 s üretici 53,5. s'de Queue full ile çöktü (100.000 mesaj), A1/A2 68. s'de düştü ve kalkmadı, A2 sessiz · acks=0 1 kayıp.
  - Sonra: 90 s kayıp 0, sorgular 5,1 s'de yeniden başladı, A2 tek "⛔ hat sessiz" alarmı, yanlış alarm 0.
  - Kod: `araclar/uretici.py` (geri basınç, teslim raporu, `--kuyruk-mesaj 500000`, `--flush-s`, `--eski-davranis`), `is/akis/surekli.py`
    (yeni), A1/A2 `--yeniden-s`, A2 `--hat-esik-s` / `--hat-kayit`, `konu_hazirla.py --zaman-tipi`.
- **4 Ara: K-18 S3A ayarı** — `spark-defaults.conf`'a `fs.s3a.directory.marker.retention keep`. A1 yığını checkpoint S3'te 12 s → 0,95 s
  (8 paralel S3A yazma 511 → 43 ms/işlem). **Ekibe duyurulmalı** (herkesin Spark işini etkiler). Açık soru: B5–B7'de neden 2–3 s idi.
- **S3 temizliği (Eren'in seçimi, 4 Ara):** B'nin deney artıkları silindi (`_checkpoint/_b7`, `_b8`; tablolar `_b7_*`, `_dog_*`, `_k11a_*`, `_k13_*`,
  `_tani_*` — 16.951 nesne; `kanit/b8/s3a-artik-silme.txt`). Sonuçları `kanit/` altında. Eski Kafka kayıtları birebir yeniden oynatılamaz.
- **Gerekçeler onaylandı (Eren, 4 Ara): K-11d, K-17, K-18.** Onay bekleyen yok.
- **Koşuyor / sıradaki:** K-19 tepe yük `b8_tepe_deneyi.sh` → `k19a` (1 üretici = 2.000/s), `k19b` (2 = tepe), `k19c` (3) — A1 uyarı gecikmesi,
  >2 s yığın, bellek, A1'in "≥ 15 sıçrama" kuralının hızla yanlış alarm üretip üretmediği. Sonra: defter K-19 + sunum §10.3 + B.csv, commit, PR.
- **Deney sonrası temizlik:** Kafka konusu şu an LogAppendTime'lı kalabilir → canlı gösterimden önce `konu_hazirla.py --sil-checkpoint`
  (varsayılan CreateTime'a döner). S3'te `_checkpoint/_b8/` ve `_b8_*` tabloları B8 artığı.

## Önceki oturum (4 Ara sonu)
- **3–4 Ara: B7 ÖLÇÜLDÜ** (K-14, defter + sunum §9; kanıt `kanit/b7/`). Koşular: `k14a` (5 koşu, A1), `k14b` (A2 canlı), `k14c` (A1 geri okumalı).
  - Tablo: MERGE ile 3 × kill -9'da **kayıp 0 / çift 0**, Σ ölçüm = Kafka kaynağı. Korumasız append (karşıt) **+200 satır, %19 şişme**.
  - Konsol uyarısı en az bir kez → A1 açılışta `akis_iot_a1`'den geri okuyor (Eren, 4 Ara): uyarı tabloya yazıldıktan sonra çökünce tekrar 0;
    uyarıdan sonraki ~30 s içinde çökünce tekrar sürüyor (sınır).
  - A2: geri okunan hafıza 17,6 s eski, kesinti 47 s, yanlış alarm 0, ikinci alarm yok.
  - Güvenlik sağlamlaştırması yapıldı: A2 akışta (iki yöntemin ortak girdisinde) ve geri okumada bilinmeyen sensör + duvar saatinden > 0,5 s ileri olay
    yok sayılır (ilk sürümde 60 s'ydi, güvenlik incelemesi yakaladı: eşik 3 s iken işe yaramıyordu);
    `konu_hazirla.py --sil-checkpoint` `akis_iot_a2`'yi de siler.
- **Onay bekleyen gerekçe yok.** K-14 gerekçesi 4 Ara'da onaylandı.
- **main:** B7 → PR #13 (e307fd8), güvenlik düzeltmesi → PR #14 (4ee50eb). A'nın PR #12'si (Z2/Z4/Z5/Z7/Z11) düzeltmeyle merge edildi (8d17201).
- **Deney artıkları:** S3'te `_b7_*` tabloları ve `_checkpoint/_b7/` duruyor (gerçek tablolarla karışmaz; `b5_s3_klasor.py sil` ile silinir).
  Kafka konusunda son duman testinin verisi var → canlı gösterim / deneyden önce `konu_hazirla.py --sil-checkpoint`.
- **Ekip mesajı — 4 Ara (gönderilecek):**
  > main'i çekin. B7 bitti, tablo şemaları değişmedi. Akış işleri çöküp yeniden başlasa da tabloda kayıp ya da çift sayım olmuyor; 3 kez fişini
  > çekerek ölçtük (K-14). Konuyu `--sil-checkpoint` ile sıfırlarsanız artık `akis_iot_a2` de siliniyor; A1'in geçmişi kalıyor.
  > C: rapor iskeleti (`rapor/bolum-XX.md`) açılınca ben 6 ve 8'i yazacağım; K-14 sayıları defterde hazır.
- **Ortam notları:** (1) Windows'ta `docker compose exec … >> dosya` arka planda yazarken bash'in aynı dosyaya eklediği satırları eziyor → işaretler
  ayrı dosyaya (deney günlüğüne) yazılmalı (B7 betikleri düzeltildi). (2) Bellek: Docker VM deneyde ~6,5 GB, Windows ~4 GB → boşta < 1 GB;
  Claude Code arka plan işini durdurabiliyor (k14a son koşusu konteynerde bitti). Uzun deneylerden önce NVIDIA Overlay / Omen / WhatsApp kapat,
  gerekirse Docker'ı yeniden başlat.
- **Sıradaki: B8 — kırılma (Z11), 6 Ara:** Kafka durdurma (üretici + A1/A2 ne yapar, toparlanma süresi, kayıp) ve/veya tepe yük (hız artırılınca
  A1'in 2 s'yi aşan yığınları, bellek). A'nın Z11'i S3 kesintisiydi → çakışma yok. Küçük dosya (`OPTIMIZE`/`VACUUM`) B8/B9'da.

## Önceki oturum (3 Ara sonu)
- **2–3 Ara: B6 KAPANDI.** İki karar, ikisi de ölçümle; kanıt `kanit/b6/`, defter K-10b + K-13 + "Düzeltme (2 Ara)", sunum §7.6 ve §8.
  - **K-10b** A2 eşik 3 s, yoklama 1 s (Eren). Koşu ortası susmalar 4,2–4,4 s (k10b1), yanlış alarm 0. Bedeli: A1'in 2 s'yi aşan yığınları
    %0,3 → %9 (uyarılar yine ≤ 3,51 s); Spark 4,46 GiB. B4'teki "4 s bedava" bulgusu yapaydı (tek fazlı benzetim) → düzeltildi.
  - **K-13** watermark 2,5 dk (Eren). Aynı 15 dk kayıt (geç oranı 0,3) 7 W ile yeniden oynatıldı (`a1_anomali.py --oynat-hiz`): 2 dk'da uyarı
    yolu %0,265 kayıp (sınırda pay yok), 2,5 dk'da iki yolda 0. Durum belleği 60 / 74 MB. Update kipinde W uyarıyı geciktirmiyor.
  - Not: k13a koşusu bellek azlığında Claude Code tarafından durduruldu; kalan analiz + 2,5 dk oynatmaları elle tamamlandı (log'da yazılı).
    Bilgisayarda boş bellek ~0,5 GB'a düşüyor → uzun deneylerden önce tarayıcı vb. kapat.
- **Onay bekleyen gerekçe yok.** K-11a 3 Ara'da onaylandı; K-10b ve K-13 gerekçeleri Eren'in onayıyla yazıldı.
- **B7'de (güvenlik incelemesi bulgusu, 30 Kas):** A2 geri okumasını sağlamlaştır — `sensorler.csv`'de olmayan anahtarları ve duvar saatinden
  ileri zamanları yok say (yoksa "şimdi" ileri kayar → toplu yanlış alarm); konu sıfırlanınca `akis_iot_a2`'yi de temizle (`--sil-checkpoint`
  şu an yalnız checkpoint'i siliyor). İkinci bulgu (`xxhash64` kasıtlı çakışma) kabul edildi: Kafka'ya yazma yetkisi gerektirir; gerekirse `sha2`.
- **İleride (B8/B9):** küçük dosya — A1 tablosunda 25 dk'da 699 dosya (ort. 6 KB) → periyodik `OPTIMIZE` + `VACUUM` (Z4 ile bağla).
  A2 çökerse tablo ≤ 30 s eski (B7'de ölç). B8 tepe yükte ilk izlenecek: A1'in 2 s'yi aşan yığınları (%9, K-10b) ve bellek (~1 GiB pay).
- **Deney tabloları** S3'te duruyor (`_k11a_*`, `_dog_*`, `_k13_*`, `_tani_*`); gerçek tablolarla karışmaz, istenirse `b5_s3_klasor.py sil` ile silinir.

### Sıradaki: B7 — yeniden başlatma ve teslim garantisi (K-14, **5 Ara**)
1. A1/A2'yi koşu ortasında öldür → yeniden başlat (aynı S3 checkpoint) → kayıp / çift sayım (tablo toplamı ↔ üretici; K-12 ayıklaması +
   MERGE idempotent mi?). 2. A2 tablosunun çökme sonrası tazeliği. 3. Yukarıdaki güvenlik sağlamlaştırması.
- **Deney düzeni (Eren, 3 Ara):** kesintisiz kontrol koşusu ↔ öldürülen koşu, aynı kayıtlı Kafka verisi (yeniden oynatma, yığın sınırları
  sabit) → tablolar satır satır karşılaştırılır. Öldürme **3× `kill -9`, biri MERGE anında**. **Karşıt deney: append** de koşulacak
  (MERGE olmasa çift sayım görünür mü). Not: append yolunda B5'ten beri Delta'nın `txnAppId/txnVersion` koruması var (aynı yığın ikinci
  kez eklenmez) → karşıt deney korumasız append ile yapılmalı, korumalı append ayrıca gösterilebilir.
- **Varsayım (ölçülecek):** tablo = tam bir kez (MERGE "değiştir", checkpoint); konsol uyarısı = en az bir kez (`isaretli_once` bellekte,
  yeniden başlayınca aynı atak için ikinci ⚠ beklenir).

### PR #12 (A, 3 Ara) — inceleme: **düzeltme istendi, sonra merge** (Eren, 3 Ara) → ✅ **merge 8d17201 (3 Ara)**
A iki düzeltmeyi ve önerileri `2d9a57c`'de yaptı; doğrulandı: eski Z5 sayıları (2,45x / 3,681 / 3,294 / 9,023) hiçbir yerde kalmadı,
her yerde 2,70x (medyan 2,59x); `A.csv` başlığı düz `tarih,kisi,…`, 57 satır × 10 sütun; Z2/Z4 ort./medyan ayrımı, Z11 DNS ve 4 sürüm notu eklendi.
Çakışma yok (CLEAN); Z2/Z4/Z7/Z11 sayıları kanıtla tutuyor. İki düzeltme:
1. **Z5 kanıt ↔ metin uyuşmuyor:** `kanit/z5-spark-opt-olcum.txt` + `A.csv` = baz ort. 9,101 · optimize ort. 3,366 / medyan 3,408 → **2,70x**;
   defter A-04, SUNUM-NOTLARI, `rapor/rol-a-bolum-5-7.md` ve mesaj = 9,023 / 3,681 / 3,294 → **2,45x** (başka koşu).
2. **`A.csv` başlığı bozuk:** `"﻿""tarih""",kisi,…` (BOM tırnağın içinde) → `utf-8-sig` ile bile ilk sütun adı `"tarih"` çıkıyor (denendi).

**A'ya mesaj (gönderilecek):**
> Eline sağlık, özellikle Z7'deki SIGKILL deneyi çok iyi bir kanıt. Merge'den önce iki düzeltme rica edeceğim:
> 1. **Z5:** kanıt dosyası ve A.csv'de 9,101 / 3,366 / 3,408 s ve 2,70x yazıyor. Defter A-04, SUNUM-NOTLARI ve rol-a-bolum-5-7.md'de
>    9,023 / 3,681 / 3,294 s ve 2,45x var. Hangisi son koşuysa hepsini ona eşitle; Spark UI görüntüleri de aynı koşudan olsun.
> 2. **A.csv başlığı:** ilk satır `"﻿""tarih""",…`, yani BOM tırnağın içinde kalmış. Okununca ilk sütunun adı `"tarih"` çıkıyor. Başlığı
>    B.csv'deki gibi BOM'suz, düz `tarih,kisi,…` yazar mısın?
>
> Öneriler (merge'i bekletmez):
> - Z2 ve Z4'teki hızlanmaları ortalamadan hesaplamışsın, ama ilk tekrar soğuk başlıyor (Z4'te küçük dosyalı tam tarama 2,04 s, sonraki
>   tekrarlar ~1,0 s). Medyanla Z4 3,21x yerine 2,47x, Z2 ise 3,52x yerine 3,65x çıkıyor. Tabloda hızlanma "Medyan" sütununun hemen yanında
>   duruyor; hangisinden hesaplandığını yazarsan karışmaz.
> - Z5'te senin ayarınla Spark'ın varsayılanı arasındaki fark küçük (koşuya göre 1,07–1,21x). Kazancın çoğu SortMerge'den Broadcast'e
>   geçişten geliyor ve AQE açıkken Spark bunu zaten kendisi seçiyor. Hoca "senin ayarın ne kattı?" diye sorabilir, cevabını hazır tut.
> - Z2'de gzip hem daha küçük (%92,13) hem daha hızlı okunuyor (3,69x). Zstd'yi seçiyorsan gerekçesini (yazma 4,55 s'ye karşı 5,40 s)
>   karar defterine açıkça yaz.
> - Z11'deki hata `UnknownHostException: s3`, yani konteyner durunca DNS adı da kalkıyor. Ölçülen şey "S3 yanıt vermiyor" değil, "ad
>   çözülemiyor"; raporda bunu bir cümleyle belirt. DESCRIBE HISTORY'de 4 sürüm görünüyor, demek ki tablo önceki koşulardan kalmış (temiz
>   bir koşuda 2 beklenir). Not düş ya da koşudan önce tabloyu sil.
> - Z11 ile çakışmıyoruz: B8'de ben Kafka kesintisini ve tepe yükü deneyeceğim.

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
