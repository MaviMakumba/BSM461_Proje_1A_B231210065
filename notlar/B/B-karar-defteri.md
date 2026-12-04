# B — Karar Defteri (Akış hattı · Şablon 3 IoT)

> Sunumda "neden?" sorusunun cevabı burada. Her karar: **bağlam → alternatifler → seçim → gerekçe (ölçüm) → bedeli → hoca sorarsa**.
> Kural: ölçülmemiş sayı yok → `[ÖLÇÜLECEK: ne, nasıl]`. Seçimi Eren yapar; asistan alternatif + ölçüm planı önerir.
> Durum etiketleri: `AÇIK` (karar bekliyor) · `KARAR` (seçildi, ölçüm bekliyor) · `ÖLÇÜLDÜ` (sayıyla desteklendi)

## Senaryo kartı ve ana gerilim (bütün kararların kökü)

| Hız | Tepe | Uyarı | Geç veri | Kayıp sınırı | Saklama | Servis p99 |
|---|---|---|---|---|---|---|
| 2.000 ölçüm/s | ×2 → 4.000/s | **5 s** | **%15, ≤2 dk** | **≤ %0,1** | 30 gün | 2000 ms |

**Gerilim:** Olayların %15'i 2 dakikaya kadar geç geliyor; sayıma girmeyen pay %0,1'i geçmemeli → watermark
neredeyse 2 dk'yı kapsamalı. Ama uyarı 5 s içinde çıkmalı → 2 dk bekleyen bir pencere uyarıyı geciktirir.
İkisi aynı sorguda birlikte sağlanamaz; hangisinden nasıl ödün verdiğimizi deneyle göstereceğiz (B6).
Kitteki `is/akis_iskelet.py` yorumu "%5, 1–10 dk" der — bu genel bir örnek; **bizim kartımız %15, ≤2 dk**.
İskeletteki konsol trigger'ı 10 s → 5 s uyarı sınırıyla zaten çelişiyor (B3'te karar).

---

## Kararlar

### K-01 · Hocanın kit güncellemesini (`KAFKA_LOG_DIRS`) almak — `DOĞRULANDI` (B0)
- **Bağlam:** Kit 24 Kas'ta güncellendi (kit commit `bf6b716`). Önceden compose'da `kafka-veri` birimi bağlıydı ama
  Kafka verisini o dizine yazmıyordu → konteyner yeniden yaratılınca konular ve offset'ler gidiyordu.
- **Alternatifler:** (1) Güncellemeyi almak · (2) Eski hâli korumak.
- **Seçim:** (1).
- **Gerekçe:** Yeniden başlatma deneyi (B7) ve Kafka kırılma deneyi (B8) "Kafka yeniden başladığında veri duruyor mu"
  sorusuna dayanıyor; veri kalıcı değilse deney Kafka'yı değil kit hatasını ölçer.
- **Bedeli:** Ekipte herkes `docker compose up -d` ile Kafka'yı yeniden yaratmalı; o ana kadarki konular kaybolur.
- **Hoca sorarsa:** *"Kafka yeniden başlarsa veri nerede?"* → Konu günlükleri `kafka-veri` Docker biriminde
  (`/var/lib/kafka/data`); `docker compose down` sonrası durur, `down -v` siler. Tek düğüm, replika 1 →
  disk giderse veri gider (üretimde RF=3, min.insync=2).

### K-02 · S3 healthcheck `localhost` → `s3` (C'nin değişikliği) — `KARAR: korunur, README'ye yazılır` (24 Kas)
- **Belirti (C):** Orijinal hâlde `bsm461-s3` 2 dk boyunca `unhealthy` kaldı → `s3-kur`, `spark`, `araclar` başlamadı.
  Hata: `wget: can't connect to remote host: Connection refused`.
- **Kök neden (bizim makinede doğrulandı, 24 Kas):** SeaweedFS 9333 portunu **yalnızca IPv4**'te dinliyor
  (`127.0.0.1:9333` ve konteyner IP'si `172.18.0.3:9333`; `netstat -tln`). Konteynerin `/etc/hosts` dosyasında `localhost`
  hem `127.0.0.1` hem `::1` (IPv6) olarak tanımlı; busybox `wget` önce `::1`'i deniyor → orada dinleyen yok → reddedildi.
  Deneme: `wget localhost:9333` → çıkış 1 · `wget 127.0.0.1:9333` → 0 · `wget s3:9333` → 0.
  (C'nin "127.0.0.1'e bağlanmıyor" yorumu tam doğru değil: 127.0.0.1'de dinliyor, sorun IPv6 çözümlemesi.)
- **Alternatifler:** (1) `s3:9333` (C'nin çözümü; Docker iç DNS'i konteyner IP'sine çözer) · (2) `127.0.0.1:9333` (IPv4'e zorlar,
  servis adına bağlı değil) · (3) orijinal (bizim ve C'nin makinesinde çalışmıyor).
- **Seçim:** (1) korunur; çalışıyor ve ekip zaten kullanıyor. (2) de eşdeğer bir çözüm; README'de ikisi de anılacak.
- **Hoca sorarsa:** *"Kiti neden değiştirdiniz?"* → healthcheck IPv6 `localhost`'a gidiyordu, servis yalnızca IPv4'te dinliyor;
  kanıt yukarıdaki üç `wget` denemesi. Hocanın makinesinde (macOS) farklı davranması çözümleme sırasının farkından olabilir (**doğrulanmadı**).

### K-03 · Dört soru (A1, A2, T1, T2) — toplu taraf `KARAR`, akış tarafı `KAPANDI` (A1 → K-09a–e, A2 → K-10 / K-10b)
- **T1 (A, 24 Kas'ta gruba yazdı):** sıcaklık, nem ve titreşim ölçümlerinin **gün içinde bölgelere göre** değişimi.
- **T2 (A):** anomali ve veri kaybı oranlarının **sensör modeli ve kurulum yılına** göre karşılaştırması (`sensorler.csv` join).
- T1 ve T2 ayrı sonuç tabloları (`iot_t1`, `iot_t2`); C'nin grafikleri bu tablolardan.
- **A1 (öneri):** son 10 dk'da normal dışına çıkan sensör (eşik) · **A2 (öneri):** susan (veri göndermeyen) sensör.
- **Neden A1–A2 birbirinin tekrarı değil:** A1 *gelen* veride eşik aşımı; A2 *gelmeyen* veriyi tespit (durum/zaman aşımı).
- **Akış ↔ toplu tekrar riski:** T2 de "anomali" ve "veri kaybı" sayıyor. Fark: T2 geçmişin toplu oranı (model/yıl
  kırılımı), A1/A2 canlı uyarı (hangi sensör, şu an). **"Anomali" tanımını A ile aynı tutmalıyız** — yoksa
  hoca "akışta anomali dediğiniz ile toplu tablodaki anomali aynı mı?" diye sorar.
- **Netleşecek (B3/B4, veriden):** "normal dışı" tanımı (sabit eşik mi, sensöre/bölgeye göre mi), "susmak" kaç dakika?

**A'nın cevapları (24 Kas):**
1. *Anomali eşiği:* A sensöre özel eşik öneriyor: her sensörün geçmişinden normal aralık bir kez hesaplanır, aynı eşik tablosu hem A1'de
   hem T2'de kullanılır. → **Ortak eşik tablosu fikri iyi.** ⚠️ **Tuzak:** Eşik her sensörün *kendi* geçmişinden
   (ör. kendi p99'u ya da ort ± 3σ) çıkarsa her sensör kendi oynaklığına göre normalleşir: gürültülü bir sensörün aralığı
   geniş olur ve anomali oranları sensörler arasında yapay biçimde eşitlenir. T2'nin sorusu "hangi model ya da
   kurulum yılı daha çok anomali üretiyor?" olduğu için bu eşitleme T2'yi anlamsızlaştırabilir. Alternatifler: bölge bazlı aralık
   (iklim farkını kapsar, sensör farkını gizlemez) · sabit fiziksel sınırlar · sensör bazlı ama dirençli (medyan ± k·MAD).
   **B3'te A ile birlikte ve veriye bakarak karar verilecek.** Eşik tablosu da sözleşmeye eklenecek (öneri: `s3a://tablolar/iot_esik`, A yazar, B okur).
2. *Veri kaybı / susma:* A, `eksik / beklenen` oranını, sensörün aktif süresini beklenen gönderim aralığına bölerek hesaplamayı öneriyor ve
   "susma kaç ölçüm sonra?" diye soruyor; 2 dk'ya kadar geç geleni kayıp saymayalım diyor. → Önce **veriden sensör başına
   gönderim aralığını ve dağılımını ölçmeliyiz** (düzenli mi, rastgele mi?). ⚠️ Akışta aralık bizim seçtiğimiz `--hiz`'e bağlı
   (--hiz 20, 200 sensör → sensör başına ~10 s; hesap, ölçüm değil). Toplu veride bu aralık farklıdır (3M olay / 200 sensör / 14 gün
   → ~81 s; hesap). Bu yüzden kural "art arda N ölçüm" olarak değil, "beklenen aralığın k katı" olarak tanımlanmalı. Ayrıca toplu veride
   geç veri sorunu yoktur, çünkü bütün olaylar S3'te. 2 dk kuralı yalnızca akışta geçerli. **B4'te karar.**
3. *Toplu veri komutu:* `docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --toplu 3000000 --gun 14`.
   A'da komut 130 kodu ile bitmiş (130 = kesilme sinyali, SIGINT), ama S3'te 14 gün, 14 dosya ve 3.000.000 kayıt sayılmış. → README'ye bu komut
   ve doğrulama adımı yazılacak.
4. *Z2 ölçümü:* A düzeltecek (aynı kayıtlar üzerinden karşılaştırma, satır sayıları, makine bilgisi). ✔

**C'nin cevabı — akış çıktı şemaları (24 Kas):**
- `akis_iot_a1`: ORTAK §6.3'teki 5 sütun yeterli (`pencere_bas, pencere_bit, anahtar, deger, esik_asildi`).
- `akis_iot_a2`: 5 sütun + **`son_gorulme TIMESTAMP`** (sensörün son veri gönderdiği an). Pano "ne zamandır susuyor"u da gösterecek.
- Statik bilgiyi (bölge, model) akışa ekleme: C, Mongo'ya yazarken `sensor_id` ile `sensorler.csv`'den zenginleştirir.

**Kapanış (4 Ara notu):** Akış tarafındaki iki açık soru veriden kapatıldı.
- "Normal dışı" tanımı → **K-09a–e:** eşik bölge × saat bazında, A'nın `iot_esik` tablosundan (504 satır; A1 ve T2 aynı tabloyu okur),
  kural 1 dk kayan pencerede sıçrama oranı > %1 VE ≥ 15 sıçrama (enjeksiyon 40/40, en çok 3,67 s, 0 yanlış alarm).
- "Susmak kaç saniye?" → **K-10 / K-10b:** sensör listesiyle yoklama, olay saatine göre eşik 3 s, yoklama 1 s (4,2–4,4 s, 0 yanlış alarm).
- A'nın sensöre özel eşik önerisi yerine bölge × saat seçildi (yukarıdaki "eşitleme" tuzağı; K-09a). Şema: `bolge` sütunu da eklendi (K-16).

### K-04 · `startingOffsets` = **earliest** — `KARAR` (B1, 24 Kas)
- **Bağlam:** Akış işi ilk kez açıldığında (checkpoint yokken) Kafka defterinin neresinden okumaya başlayacak?
  Checkpoint varsa bu ayar **yok sayılır**; iş checkpoint'teki offset'ten devam eder.
- **Alternatifler:**
  | | earliest (baştan) | latest (şu andan) | zaman damgasıyla (`startingOffsetsByTimestamp`) |
  |---|---|---|---|
  | Artı | Hiçbir olay atlanmaz; iş üreticiden geç açılsa da sayım tam → deney ölçümü güvenilir | Canlı sistemin ilk kurulumunda doğal; eski olaylar için uyarı yağmaz | "Şu saatten itibaren" — ikisinin arası |
  | Eksi | Konuda eski mesaj varsa onları da işler → her deneyden önce konu + checkpoint temizlenmeli. Checkpoint kaybolursa yeniden işler → **çift sayım** | İş açılana kadar (~20–30 s) gelen olaylar hiç okunmaz → deneyde sahte "kayıp". Checkpoint kaybolursa aradaki veri **sessizce atlanır** | Karmaşık; deneylerimize katkısı yok |
- **Seçim (Eren):** **earliest** — *"deneylerde hiçbir olay kaçmasın diye."*
- **Uygulama kuralı:** Her deneyden önce konu silinip yeniden oluşturulur ve checkpoint klasörü silinir (README/deney betiklerine yazılacak).
- **İdeal durum (gerçek sistem):** İlk kurulumda `latest` (ya da zaman damgasıyla başlangıç) + **checkpoint kalıcı ve yedekli** (S3'te, çoğaltılmış).
  Sonraki her başlatma checkpoint'ten devam eder. Checkpoint kaybı bir olaydır (incident): `latest` kaybı gizler, `earliest` ise çift sayım üretir.
  Çift sayıma karşı sink idempotent olmalıdır (K-14). Yani bu ayar asıl güvenceyi sağlamaz, asıl güvence checkpoint'tir.
- **Hoca sorarsa:**
  - *"earliest/latest farkı?"* → defterin başı ↔ şu an; yalnızca ilk açılışta geçerli.
  - *"İş yeniden başlarsa nereden devam eder?"* → checkpoint'teki offset'ten; `startingOffsets` yok sayılır (B7'de gösterilecek).
  - *"latest geç gelen olayı kaçırır mı?"* → Hayır. `latest` *offset* (yazılma sırası) ile ilgilidir, *olay zamanı* ile değil.
    İş açıldıktan sonra Kafka'ya yazılan geç bir olay okunur.
  - *"Checkpoint silinirse?"* → latest: sessiz kayıp · earliest: çift sayım.

### K-05 · Kafka konusu `sensorler` = **3 bölüm** — `KARAR` (B2, 24 Kas)
- **Bağlam:** Bölüm sayısı, aynı anda kaç okuyucunun paralel çalışabileceğini belirler. Sonradan **azaltılamaz**;
  artırılırsa anahtar→bölüm eşlemesi değişir (geçişte anahtar başına sıra bozulur).
- **Ölçüm (B2 ölçümleri §2-3):** 20.000 olaylık yığın (tepe × 5 s) 1/3/6/12 bölümde ort. 617/507/516/508 ms → hepsi 5.000 ms'nin
  çok altında; 3'ten sonra kazanç yok. Denge (`sensor_id`): 3 bölüm 1,064 · 6 bölüm 1,399 · 12 bölüm 1,450.
- **Alternatifler:** 1 (basit, büyümeye kapalı) · **3** · 6 (büyüme payı, ama dengesiz ve bugün kazanç yok).
- **Seçim + gerekçe (Eren):** *"Ölçümde 1, 3, 6 ve 12 bölümün hepsi tepe yükü 5 saniyenin çok altında işledi; 3 bölüm en dengeli
  dağılımı verdi ve gelecekte üç makineye bölmeye izin veriyor."*
- **Bedeli:** Yük ~10 katına çıkarsa (ölçülen kapasite ~39.000 olay/s ≈ tepe × 10) tek makine sınıra gelir; o zaman bölüm artırımı
  + çok makine gerekir → C'nin Z1 10×/100× tartışmasına bağlanır.
- **Uygulama:** Konu, otomatik oluşmaya bırakılmadan `is/akis/konu_hazirla.py` ile açıkça 3 bölüm / replika 1 kurulur
  (yönerge Adım 11.1; K-04 gereği her deneyden önce de çalıştırılır).
- **Hoca sorarsa:**
  - *"Neden 3?"* → yukarıdaki cümle + tablo.
  - *"Yük 10 katına çıkarsa?"* → ~39.000/s ölçülen kapasite sınırı; bölüm artırılır, okuyucular birden çok makineye yayılır.
    Bölüm artırımı anahtar eşlemesini değiştirir, bu yüzden geçiş planlı yapılır.
  - *"Bölümü azaltabilir misiniz?"* → Hayır, Kafka izin vermez; yeni konu açıp taşımak gerekir.
  - *"Replika neden 1?"* → Kitte tek Kafka düğümü var. Üretimde RF=3, `min.insync.replicas=2` olmalı (Z0 garanti tablosu).

### K-06 · Kafka anahtarı = **`sensor_id`** — `KARAR` (B2, 24 Kas)
- **Bağlam:** Anahtar, mesajın hangi bölüme yazılacağını belirler (hash(anahtar) mod bölüm sayısı). Aynı anahtar → aynı bölüm → o
  anahtarın mesajları **yazılma sırasıyla** durur.
- **Ölçüm (3 bölüm, en dolu ÷ ortalama):** `sensor_id` 1,064 · anahtarsız 1,007 · `bolge` 1,700 (bir bölüm diğerinin ~4 katı).
- **Alternatifler:** **`sensor_id`** · anahtarsız (en dengeli; sensör başına sıra yok) · `bolge` (7 değer → sıcak bölüm).
- **Seçim + gerekçe (Eren):** *"Aynı sensörün ölçümleri aynı bölümde geliş sırasıyla kalsın diye sensor_id seçtim; 3 bölümde dağılım
  dengeli (1,06), bölge anahtarı ise bir bölümü 4 kat doldurdu."*
- **Dürüst sınır:** Spark sorgularımız sensöre göre gruplarken veriyi zaten yeniden dağıtıyor (shuffle) ve olay zamanına göre
  sıralıyor. Bu yüzden A1 ve A2'nin sonucu anahtar seçimine bağlı değil. Anahtarın getirisi şunlar: Kafka'yı doğrudan okuyan başka tüketiciler
  için sensör başına sıra, aynı sensörün tekrar kopyalarının aynı bölüme düşmesi ve ileride "her sensörün son durumu" için log
  compaction imkânı. Sıra **yazılma** sırasıdır, olay zamanı sırası değil (B1: 144 mesaj geri gitti).
- **Hoca sorarsa:**
  - *"Sıra nerede garanti?"* → Yalnızca aynı bölüm içinde, yazılma sırası olarak; konunun tamamında garanti yok.
  - *"Bölüm sayısını artırırsanız?"* → 6'da 1,40, 12'de 1,45: 200 anahtar az olduğu için denge bozuluyor.
  - *"Sıcak sensör olursa?"* → Bir sensör çok yoğun gönderirse bölümü ısınır; çözümü tuzlama (sensor_id + rastgele ek),
    bedeli sensör başına sıranın kaybı. (Z3 C'de; C'nin ölçümüyle bağlanacak.)

### K-07 · Üretici: **`acks=all` + idempotent açık** — `KARAR` (B2, 24 Kas)
- **Bağlam:** `acks` üreticinin bir mesajı ne zaman "yazıldı" sayacağını belirler. `0` = onay beklemez · `1` = yalnızca lider bölüm
  yazınca · `all` = bütün eşzamanlı kopyalar (ISR) yazınca. Idempotent üretici, ağ hatasında yeniden gönderilen mesajın
  ikinci kez yazılmasını üretici kimliği + sıra numarasıyla engeller (bölüm içi sırayı da korur).
- **Ölçüm (B2 ölçümleri §4):** Dört ayarın hızı 47.839–48.623 olay/s → fark %1,6'nın altında, anlamlı değil. Tekrar her ayarda ~%0,2.
- **Alternatifler:** **all + idempotent** · `1` (lider çökerse ve kopyalanmamışsa kayıp) · `0` (sessiz kayıp; en hızlı).
- **Seçim (Eren):** all + idempotent açık. **Gerekçe cümlesi asistan taslağıdır, Eren okuyup kabul etti (YZ beyanına yazılacak):**
  *"Kartımızda kayıp sınırı %0,1; gerçek sistemde bir Kafka sunucusu çökerse yalnızca bütün kopyaları yazılmış mesajı onaylatmak
  kaybı önler. Kitte tek sunucu olduğu için bu güvencenin bedeli ölçülemedi: dört ayar arasında fark %1,6'nın altında kaldı."*
- **Bedeli (gerçek sistemde):** Her mesaj için en yavaş kopyanın yazmasını beklemek → gecikme artar. `min.insync.replicas=2` ile
  birlikte kullanılır; kopyalardan biri düşerse yazma reddedilir (C'yi A'ya tercih: tutarlılık > kullanılabilirlik).
- **Neden fark çıkmadı (hoca sorarsa):** (1) Kitte replika 1 → `all` = `1`. (2) Darboğaz Python üreticisi (CPU), Kafka değil.
  (3) Ağ hatası yok → yeniden deneme yok → idempotentin düzelteceği bir şey yok.
- **Faydasını gösterme planı → B8:** Üretim sürerken Kafka'yı durdur/başlat; aynı deneyi `--acks 0` ve `--acks all` ile yap → kaybolan
  mesaj sayısını karşılaştır. Ayrıca `Queue full` çökmesi (100.000 mesaj kaybı) Z11 satırı.
- **Hoca sorarsa:**
  - *"Idempotent açıkken neden tekrar var?"* → B1 bulgu 3: tekrarlar uygulama düzeyinde (iki ayrı `send`).
  - *"acks=all neden yavaşlatmadı?"* → yukarıdaki üç neden.
  - *"acks=all mesaj kaybını tamamen önler mi?"* → Hayır. Üreticinin yerel kuyruğundaki, henüz gönderilmemiş mesajları korumaz
    (Queue full bulgusu); uygulama hatayı yakalayıp beklemeli/yeniden denemeli.

### K-09a · "Normal dışı" tanımı = **bölge × günün saati tabanı, medyan ± 5 × dirençli ss** — `KARAR (B + A)`, A onayladı 28 Kas: T2'de birebir bu kural (B3, 24 Kas)
- **Teslim (28 Kas, A, PR #6):** `s3a://tablolar/iot_esik` (Delta, Spark kesin `percentile`) B'nin DuckDB referansıyla birebir aynı: 504/504 satır,
  medyan ve dss farkı 0,0 (`is/akis/esik_karsilastir.py`, B'nin makinesinde bağımsız çalıştırıldı). İki ayrı motor, aynı sonuç.
- **Kural:** Bir ölçüm (sıcaklık, nem ya da titreşim), kendi bölgesinin o saatteki medyanından **5 × dirençli ss**'den fazla saparsa
  anomalidir. Dirençli ss = 1,4826 × MAD. Eşik tablosu: 7 bölge × 24 saat × 3 ölçü = 504 satır, toplu veriden **bir kez** hesaplanır.
  Akış (A1) ve toplu (T2) aynı tabloyu kullanır. Öneri: A yazar → `s3a://tablolar/iot_esik`, B okur. Saat = `olay_zamani`'nın saati (UTC); iki tarafta aynı.
- **Ölçüm (B3 bulguları):** 3σ kuralı nemde sıçrama yokken %0,25 işaretliyor (≈ saniyede 5 sahte alarm, hesap). Plato testi:
  k=4/5/6'da titreşim %0,402/0,399/0,399, sıcaklık (bölge×saat) %0,400/0,399/0,399 → gerçek sıçramalar. Yalnız bölge tabanında sıcaklıkta
  plato yok (günlük ~8 °C döngü). Bölge×saat tabanı normal oynamayı ~4 kat daraltıyor (dss 3,96 → ~1,0 °C).
- **Alternatifler:** (1) sensöre göre ort ± 3σ (%0,67) · (2) bölgeye göre ort ± 3σ (%0,68) · **(3) bölge×saat, dirençli, k=5 (%0,40)**.
- **Seçim (Eren):** (3). **Gerekçe cümlesi asistan taslağıdır, Eren kabul etti:**
  *"Normal değer bölgeye ve günün saatine göre değişiyor; bu tabanla 5 katlık eşikte alarm oranı k arttıkça sabit kaldı (%0,40), yani
  yalnızca gerçek sıçramaları yakalıyor. 3σ kuralı ise nemde hiç sıçrama yokken saniyede yaklaşık 5 sahte alarm üretiyordu."*
- **Bedeli / sınırı:** 5 kattan küçük gerçek sapmaları kaçırır (ör. yavaş kayan, "drift" eden sensör). Bu tür bir arıza sıçrama değil eğilimdir,
  ayrı bir yöntem ister (raporda sınırlılık). Eşik tablosu geçmişten hesaplandığı için mevsim değişince yeniden hesaplanmalı.
  Sensör bazlı eşiğin "T2'yi eşitler" riski bu veride çıkmadı (sensör ≈ bölge: %0,672 ↔ %0,675).
- **Hoca sorarsa:**
  - *"Neden 3σ değil?"* → normal dağılımda 3σ dışı zaten ~%0,27'dir; nem tam bunu verdi → sahte alarm. Plato testi tablosu.
  - *"Neden ortalama değil medyan?"* → sıçramalar ortalamayı ve ss'yi şişiriyor: titreşim klasik ss 0,17, gerçek oynama 0,05.
  - *"Neden saat?"* → günlük ~8 °C döngü; saati katmazsak öğlen normal olan sıcaklık gece "normal" sayılır ya da tersi.
  - *"Akıştaki anomali ile T2'deki aynı mı?"* → Evet, aynı eşik tablosu.

### K-08 · Trigger (mikro-yığın aralığı) = **2 s** — `KARAR` (B3, 24 Kas)
- **Bağlam:** Spark veriyi yığınlar hâlinde işler. En kötü uyarı gecikmesi ≈ trigger + yığın işleme süresi. Kitin iskeleti 10 s kullanıyor → kartı ihlal eder.
- **Ölçüm (B3 bulguları 2):** en kötü gecikme maks: 1 s → 1,77 s · **2 s → 2,43 s** · 5 s → 5,65 s (26 yığının 18'i > 5 s).
- **Alternatifler:** 1 s (en hızlı, iki kat yığın/dosya) · **2 s** · 5 s (sınırı aşıyor) · kit varsayılanı 10 s.
- **Seçim (Eren). Gerekçe cümlesi asistan taslağıdır, Eren kabul etti:** *"Ölçümde en kötü uyarı gecikmesi trigger 2 sn'de 2,4 sn,
  5 sn'de 5,65 sn çıktı; 5 sn trigger kartın sınırını yığınların çoğunda aşıyor. 1 sn daha hızlı ama iki kat fazla küçük dosya üretiyor;
  2 sn sınırın yarısında kalarak ikisini dengeliyor."*
- **Bedeli:** Delta'ya her 2 s'de bir commit → çok sayıda küçük dosya (günde ~43.200 yığın, hesap). Çaresi Delta `OPTIMIZE` / sıkıştırma (B5'te ölçülecek).
- **Hoca sorarsa:** *"Neden 5 s değil, kart 5 s diyor?"* → gecikme = bekleme + işleme; 5 s trigger + ~0,5 s işleme > 5 s, ölçtük.
  *"Continuous processing (sürekli kip) neden değil?"* → Spark'ın deneysel kipidir, pencere/toplulaştırma desteklemez ve yalnızca en az bir kez garanti verir.

### K-09b · A1 yöntemi = **10 dk pencerede sensörün sıçrama ORANI, her yığında güncellenir (update + MERGE)** — `KARAR` (B3, 24 Kas)
- **Bağlam:** Anlık yol (her sıçramaya uyarı) saniyede ~12 uyarı üretti; 10 dk penceresinde 200 sensörün 197'si "eşik aştı". Toplu veride
  190 sensörün sıçrama oranı %0,2–0,4 (bağımsız tekil sıçramalar = ölçüm hatası), 10 TX-200 sensörü %2,0–2,7 (kümeli; anomali sonrası
  anomali %36). %0,4–2,0 bandı boş.
- **Kural:** Sensör, 10 dk'lık pencerede **sıçrama oranı > %1** ve **en az N ölçüm** varsa normal dışıdır (N bu bölümde ölçülecek). Satır her
  yığında güncellenir (`update` kipi); Delta'ya `foreachBatch` + `MERGE` (pencere_bas, anahtar) ile yazılır (B5). Geç ölçümler watermark
  süresince pencereyi düzeltir.
- **Alternatifler:** (1) her sıçramaya uyarı: ~2 s ama 12 uyarı/s, sağlam sensörlere de uyarı · (2) pencere + append: kesin ama 2–12 dk ·
  **(3) pencere oranı + update**.
- **Seçim (Eren). Gerekçe cümlesi asistan taslağıdır, Eren kabul etti:** *"Veride her sensör ara sıra tekil sıçrama yapıyor (%0,2–0,4), oysa
  arızalı 10 sensör %2,0–2,7 oranında ve kümeli sıçrıyor. Bu yüzden 'normal dışı sensör'ü tek bir ölçümle değil, 10 dakikalık penceredeki
  sıçrama oranıyla (%1 eşiği) tanımladım ve satırı her 2 saniyede güncelleyerek 5 saniye sınırını koruyorum."*
- **Bedeli / sınırı:** Pencere başında az ölçüm varken oran oynak → "en az N ölçüm" şartı tespiti geciktirir. Sabit (tumbling) pencerede her
  10 dk'da sayım sıfırlanır → arızalı sensör her pencerenin başında N ölçüm boyunca görünmez (kayan pencere çözer, ama durum 10 kat büyür).
  `update` kipi satırı değiştirir → okuyan taraf (C) satırın kesinleşmediğini bilmeli (pencere_bit + watermark geçince kesin).
- **Hoca sorarsa:**
  - *"5 s'yi nasıl tutturdunuz, pencere 10 dk değil mi?"* → Pencerenin kapanmasını beklemiyorum; oran eşiği aşıldığı yığında satır güncelleniyor (~2 s).
    Kesin sayı, pencere bitip watermark geçince oluşuyor. Hız ve kesinlik iki ayrı an.
  - *"Neden %1?"* → Veride sağlam sensörler en fazla %0,4, arızalılar en az %2,0; %1 boşluğun ortası.
  - *"Tek sıçramayı neden uyarmıyorsunuz?"* → 190 sağlam sensörün hepsinde var; sıçramadan sonraki ölçüm %0,3 ihtimalle anomali, yani bağımsız ölçüm hatası.
- **Not (25 Kas):** "en az N ölçüm" şartı K-09c ile **"en az 12 sıçrama"** olarak değişti.

### K-09c · Oran kuralının ikinci şartı = **en az 12 sıçrama** (ölçüm sayısı yerine) — `KARAR` (B3, 25 Kas)
- **Bağlam:** Pencere başında az ölçüm varken oran oynak: 1 sıçrama / 50 ölçüm = %2 → sağlam sensöre yanlış alarm. Bunu önlemenin iki yolu var.
- **Ölçüm (20 dk akış, 600 sensör-pencere, kanıt `kanit/b3/oran-analiz.txt`):**
  - "ölçüm ≥ N": yanlış alarm N=200 → 33 · N=500 → 6 · N=1000 → 0. Ama N=1000 = sensör başına ~100 s (10 ölçüm/s) → her pencere başında 100 s kör.
  - "sıçrama ≥ m": m=8 → 3 · m=10 → 0 · **m=12 → 0**. Sağlam sensörün oran > %1 iken ulaştığı en büyük sıçrama sayısı **8**.
- **Alternatifler:** (a) ölçüm ≥ 1000 · (b) sıçrama ≥ 10 (sıfır yanlış alarmın sınırında, payı yok) · **(c) sıçrama ≥ 12** (8'in üstünde 4 pay).
- **Seçim (Eren). Gerekçe cümlesi asistan taslağıdır, Eren kabul etti:** *"Sağlam sensörler 20 dakikalık akışta tesadüfen en fazla 8 sıçramaya
  ulaştı; 12 eşiği 600 sensör-pencerede sıfır yanlış alarm verirken, yarı yarıya sıçrayan bir arıza atağını birkaç saniyede yakalaması
  bekleniyor (hesap; enjeksiyonla ölçülecek, K-09d). Ölçüm sayısına dayalı eşik ise her pencere başında 100 saniye kör kalıyordu."*
- **Kod:** `a1_anomali.py --min-sicrama 12` (varsayılan); `esik_asildi = oran > %1 VE anomali_sayisi ≥ 12`. Bu, otomatik incelemenin
  "az ölçümlü sensör muaf kalıyor" bulgusunu (#2) da kapattı.
- **Bedeli / riski (hesap, `[ÖLÇÜLECEK]` K-09d'de):**
  - 12 sıçrama atakta ~2,4 s'de dolar (10 ölçüm/s × %50 = 5 sıçrama/s) + ~1,1 s sistem gecikmesi ≈ 3,5 s.
  - ⚠ **Oran seyrelmesi:** Atak pencerenin sonlarına doğru başlarsa, pencerede biriken normal ölçümler oranı aşağı çeker.
    Pencerenin 9. dakikasında başlayan atakta oranın %1'i geçmesi ~8 s sürer (hesap: (0,003·n + 5t) > 0,01·(n + 10t)).
    Kabaca pencerenin ikinci yarısında başlayan ataklar 5 s'yi aşabilir. Enjeksiyon deneyi bunu ölçecek; doğrulanırsa çözüm
    seçenekleri: daha kısa pencere (ör. 1–2 dk), kayan pencere veya "son X ölçümde oran" — o zaman K-09e olarak karar verilecek.
- **Hoca sorarsa:** *"12 nereden?"* → sağlamlarda en çok 8 gördük, 10 sıfır verdi, 2 adım pay bıraktık. *"Az ölçümlü sensör kaçar mı?"* →
  Hayır, artık ölçüm sayısına değil sıçrama sayısına bakıyoruz; 12 sıçramayı dolduran her sensör değerlendirilir.

### K-09d · A1'in doğrulanması = **arıza enjeksiyonu** — `ÖLÇÜLDÜ` (B3, 25 Kas karar · 28 Kas deney `enj1`)
- **Bağlam:** Toplu veride arıza her gün bir kez, 10 TX-200 sensöründe aynı anda, ~1–2 saatlik atak (tepe saatte oran %50,28). 20 dk'lık akış
  deneyine denk gelmedi → kuralın gerçek arızayı yakaladığını akışta henüz görmedik.
- **Alternatifler:** (a) üreticiyi saatlerce çalıştırıp atağı beklemek · (b) toplu veriyi Kafka'ya yeniden oynatmak (replay) · **(c) enjeksiyon:**
  normal akış sürerken sensor-050…059 için toplu veride ölçülen atak davranışını (%50 oran, gerçek sapma büyüklükleri, bölge×saat medyanına
  eklenerek) Kafka'ya basmak.
- **Seçim (Eren). Gerekçe cümlesi asistan taslağıdır, Eren kabul etti:** *"Arıza atakları günde bir kez rastgele bir saatte geldiği için akışta
  beklemek pratik değil; toplu veride ölçtüğüm atak davranışını (oran %50, gerçek sapma büyüklükleri) akışa enjekte ederek tespit süresini
  doğrudan ölçtüm."*
- **Ölçülecekler:** tespit süresi (atak başı → ⚠ satırı) medyan/maks; atağın pencere içindeki başlangıç anına göre (başta / ortada / sonda);
  aynı sürede yanlış alarm sayısı. Kanıt `kanit/b3/enjeksiyon-*.txt`, satırlar `B.csv`.
- **Bedeli:** Sentetik atak gerçek atağın kopyası değil, ölçülen özellikleri taşıyan bir modeli. Raporda "enjeksiyon" diye açıkça yazılacak.
- **Artısı:** Aynı araç canlı gösterimde (B9) ve Z11 kırılma deneyinde (B8) kullanılacak: "şimdi bir arıza başlatıyorum, 3 saniyede uyarı".
- **Hoca sorarsa:** *"Kendi verinizi kendiniz mi uydurdunuz?"* → Hayır: atağın oranı ve sapma büyüklükleri toplu veriden ölçüldü; yalnızca
  zamanlamasını biz seçtik, çünkü gerçek atak günde bir kez geliyor.
- **Deney (28 Kas, `enj1`)** · araçlar `is/olcum/b3_atak_sapma.py`, `b3_ariza_enjeksiyonu.py`, `b3_enjeksiyon_deneyi.sh`, `b3_enjeksiyon_analiz.py`, `b3_enjeksiyon_pay.py`:
  - Atak şekli (toplu veri): atak saatinde sıçrama payı medyan **%50,5** (sensör-saat çeyrekleri 45,4–54,5); sıçramada sıcaklık +27,2 °C, titreşim +2,57.
  - Enjeksiyon: sensor-050…059, sensör başına 10 sıçrama/s (normal üretici ~9,6/s ölçüldü), 30 s, 3.102 gerçek sapmadan örnekleme.
    Kafka'dan geri okunan pay **%51,5–53,9** → enjeksiyon hedefi tutturdu.
  - Zamanlama: 4 atak ayrı pencerelerde, pencerenin 5./300./570./595. saniyesinde. Doğal arıza saati (o gün TR 17:00) dışında.
  - **Sonuç (canlı):** 40/40 yakalandı · medyan 4,44 s · en çok **6,34 s** · 5 s içinde **27/40**. Konuma göre en çok: 2,76 / 4,44 / 6,34 / 5,36 s.
    Süreler yığın sınırlarında kümeleniyor (2,4 / 4,4 / 6,3 s, K-08). **Yanlış alarm 1** (sağlam sensor-129, pencere başında 12/966 = %1,24;
    pencerenin tamamında %0,45; Kafka'dan geri okununca 12 gerçek sıçramanın ilk 90 s'de kümelendiği görüldü).
  - **Yorum:** Kural arızayı her seferinde yakalıyor ama sabit pencerede oranın paydası değişken: pencere sonunda yavaş (kart 5 s'yi aşıyor),
    pencere başında oynak (yanlış alarm). → **K-09e**.
  - **Bedeli (enjeksiyonun):** Atak sırasında o 10 sensörün mesaj hızı ikiye çıkıyor (normal mesajları durduramıyoruz). Oran ve sapma gerçek,
    hız değil. Raporda "enjeksiyon" diye açık yazılır.

### K-09e · A1 pencere biçimi = **1 dk kayan pencere (10 s adım), oran > %1 VE ≥ 15 sıçrama** — `ÖLÇÜLDÜ` (B3, 28 Kas · canlı deney `enj2`)
- **Bağlam:** K-09d'de 13/40 tespit 5 s'yi aştı (en çok 6,34 s) ve pencere başında 1 yanlış alarm çıktı. İkisinin kökü aynı: 10 dk sabit
  pencerede oranın paydası 0'dan ~5.800'e büyüyor.
- **Yöntem: çevrimdışı tekrar oynatma.** `enj1`'in 5.713.756 mesajı aynı sırayla 7 kurala verildi (`is/olcum/b3_k09e_karsilastir.py`).
  Uyarı = kuralın (sensör, pencere) için ilk doğru olduğu an. Doğrulama: R0 (mevcut) çevrimdışında da aynı tek yanlış alarmı verdi.
  Canlı süre ≈ çevrimdışı + ~1,6–2,3 s (R0'ın canlı ve çevrimdışı süreleri karşılaştırılarak ölçüldü: 2 s yığın + işleme).
- **Ölçüm (`kanit/b3/k09e-karsilastirma.txt`, 1.199 sensör-pencere):**

  | Kural | Tespit | Çevrimdışı en çok | Canlı tahmini en çok | Yanlış alarm |
  |---|---|---|---|---|
  | R0 mevcut: 10 dk sabit, >%1 ve ≥12 | 40/40 | 4,73 s | **6,34 s (ölçüldü)** | 1 |
  | R1 2 dk sabit, >%1 ve ≥12 | 40/40 | 1,14 s | ~3,4 s | 2 |
  | R2 10 dk kayan (1 dk adım), >%1 ve ≥12 | 40/40 | 1,14 s | ~3,4 s | 4 |
  | R3 son 60 s'de ≥12 (tam kayan, Spark akışında doğrudan yok) | 40/40 | 1,14 s | ~3,4 s | 0 |
  | R4 1 dk kayan (10 s adım), ≥12 | 40/40 | 1,14 s | ~3,4 s | 0 |
  | R4b 1 dk kayan (10 s adım), >%1 ve ≥15 | 40/40 | 1,44 s | ~3,7 s | 0 |
  | R4c 1 dk kayan (10 s adım), >%1 ve ≥20 | 40/40 | 1,94 s | ~4,2 s | 0 |

- **Marj (`kanit/b3/k09e-marj.txt`):** 190 sağlam sensörün herhangi bir 60 s'de en çok sıçrama sayısı **10** (sensor-129), çoğu 5–7.
  Atakta dakikada ~600 sıçrama. → 12 eşiği sağlamın 2 üstünde; 15 → 5 üstünde; 20 → 10 üstünde.
- **Bedeller:** Kayan pencerede her olay W/adım pencereye girer (R4: 6 kat durum satırı, yalnız sayaç → küçük). R2 10 kat ve en çok yanlış alarm.
  1 dk pencere "son 10 dakikada normal dışı" sorusunu değiştirmez: tespit 1 dk'lık kayan sayımla, rapor satırı yine 10 dk pencere başına
  (`akis_iot_a1`: o 10 dk'da en az bir kez tetiklendiyse `esik_asildi`) → B5'te foreachBatch MERGE ile.
  "Canlı tahmini" sütunu ölçüm değil; seçilen kural canlıda yeniden enjeksiyonla ölçülecek (`enj2`).
- **Seçim (Eren): R4b. Gerekçe (Eren, 30 Kas):** *"Enjeksiyon deneyinde 10 dakikalık sabit pencere
  pencere sonunda 5 saniyeyi aştı ve pencere başında yanlış alarm verdi; ikisinin kökü paydanın sürekli büyümesi. Aynı veride yedi kuralı
  karşılaştırdım; 1 dakikalık kayan pencere her ikisini de çözdü. Eşiği 15 seçtim çünkü sağlam sensörlerin bir dakikadaki en yüksek
  sıçrama sayısı 10 ölçüldü; 15, bunun 5 üstünde ve tespite yalnızca 0,3 saniye ekliyor. Canlı deneyde 40 atağın 40'ı en çok 3,67
  saniyede, sıfır yanlış alarmla yakalandı."*
- **Canlı doğrulama (`enj2`, aynı 4 konum × 10 sensör, `kanit/b3/enjeksiyon-sonuc-enj2.txt`):**

  | Konum | R0 (`enj1`) en çok | **R4b (`enj2`) en çok** |
  |---|---|---|
  | Başı (5. s) | 2,76 s | **3,00 s** |
  | Ortası (300. s) | 4,44 s | **2,62 s** |
  | Sonu (570. s) | 6,34 s | **2,56 s** |
  | Sınır (595. s) | 5,36 s | **3,67 s** |
  | Toplam | 40/40 · medyan 4,44 · 27/40 ≤ 5 s · 1 yanlış alarm | **40/40 · medyan 2,81 · 40/40 ≤ 5 s · 0 yanlış alarm** |

  Çevrimdışı tahmin (en çok ~3,7 s) canlıda tuttu (3,67 s). Konum artık süreyi belirlemiyor; süreler yalnızca hangi 2 s'lik yığına düştüğüne göre değişiyor.
- **Bulunan hata (enj2):** üst üste binen 6 kayan pencere aynı yığında gelince sensör başına 6 ⚠ basılıyordu (230 satır). Düzeltildi: yığın içinde
  (10 dk rapor penceresi, sensör) başına tek satır. Kayıtlı uyarılar düzeltilmiş süzgeçten geçirildi → 50 satır (40 ilk uyarı + son atak 16:40
  rapor penceresine taştığı için 10 doğru ikinci uyarı). Tespit süreleri etkilenmedi (ilk uyarı anı aynı).
- **Bedeli:** Her olay 6 kayan pencereye girer → durum 6 kat (yalnız sayaç; 200 sensör × ~18 açık pencere). "Son 10 dakika" sorusu raporlamada
  korunur: `akis_iot_a1` satırı 10 dk rapor penceresi başına (B5). Eşik 15'in güvenlik payı yalnızca bir ~50 dk'lık deneyde ölçüldü (sağlam en çok 10).
- **Hoca sorarsa:**
  - *"Soru 'son 10 dakika' diyor, neden 1 dakika?"* → Tespit 1 dakikalık kayan sayımla, rapor 10 dakikalık pencereyle. 10 dk'lık oranın paydası
    pencere sonunda 5.800'e çıkıyor ve atağı 6,3 s geç yakalıyordu; ölçtük.
  - *"15'i nereden buldunuz?"* → Sağlam 190 sensörün herhangi bir dakikadaki en çok sıçraması 10; atakta dakikada ~600. 15 aradaki boşluğun
    alt ucuna yakın: hızlı ama sağlamdan 5 uzak.
  - *"Kuralları nasıl karşılaştırdınız?"* → Deneyin 5,7 milyon mesajını aynı sırayla her kurala verdik (çevrimdışı tekrar oynatma); yöntemi,
    mevcut kuralın canlı sonucunu (aynı yanlış alarm dahil) yeniden üreterek doğruladık; seçileni canlıda tekrar ölçtük.

### K-10 · A2 yöntemi = **her yığında `son_gorulme` tablosu + `sensorler.csv` yoklaması (foreachBatch)**, şimdi = en yeni olay saati, eşik 4 s (→ **3 s / yığın 1 s, K-10b**) — `ÖLÇÜLDÜ` (B4, 28 Kas · canlı yarış `yaris1`)
- **Bağlam:** A2 "gelmeyen" veriyi arar. İki tuzak ölçüldü (B4 bulguları): (1) sensör susunca eski ölçümleri ~2 dk geç gelmeye devam ediyor →
  varış saatine bakan kural susmayı 98–118 s geç görür; (2) kart 5 s uyarı istiyor, sağlıklı sensörde normal sessizlik en çok ~2,1 s.
- **Üç alt karar (Eren, 28 Kas):**
  1. **Son görülme = sensörün en büyük `olay_zamani`'sı** (varış değil) — ölçümle zorunlu (madde 1).
  2. **Şimdi = bütün sensörlerdeki en büyük `olay_zamani`** (duvar saati değil) — Kafka/üretici takılırsa şimdi de durur, 200 sensöre birden
     yanlış alarm çıkmaz (boru hattı arızası ↔ sensör arızası). Benzetimde duvar saati 2,5 s eşikte 1 yanlış alarm verdi, olay saati 0.
  3. **Eşik 4 s** — benzetimde 2,5 / 3 / 4 s aynı gecikmeyi verdi (2 s yığına yuvarlanıyor) → en geniş payı (sağlam en uzun boşluğun ~2 katı) bedavaya aldık.
     **→ 2 Ara: K-10b ile 3 s'ye indi** ("bedava" bulgusu yapaydı; bkz. "Düzeltme (2 Ara)").
- **Alternatifler ve ölçüm (`kanit/b4/a2-sonuc-yaris1.txt`; 30 dk, 3,5 M mesaj, iki yöntem AYNI işte AYNI veride; `sensor-001` girişte atıldı = "hiç göndermeyen"):**

  | | **B: tablo + liste (seçilen)** | A: `applyInPandasWithState` + olay saati zaman aşımı | C: pencerede sayım |
  |---|---|---|---|
  | Yakalanan | **7/7** | 5/7 | denenmedi |
  | Yanlış alarm | 0 | 0 | — |
  | Gecikme (son ölçüm → alarm) | **4,6 / 5,0 / 5,1 s** | 7,3 / 7,9 / 8,2 s | ≥ watermark (2 dk) |
  | Kaçırdığı | — | baştan susan `sensor-057`, hiç göndermeyen `sensor-001` | gelmeyen sensör için satır hiç oluşmaz |
  | Kit | değişmez | pandas + pyarrow gerekir (yok) | değişmez |

  A'nın farkı: zaman aşımı ancak bir sonraki yığında işleniyor (+2,4–3,1 s); durum yalnız veri gönderen sensöre açılıyor; watermark 0 s geriye
  tarihli geç mesajları attığı için koşu başında susan sensörün durumu hiç açılmadı. C'yi ölçmeden eledik: Spark gelmeyen anahtar için satır üretmez.
- **Seçim (Eren): B. Gerekçe (Eren, 30 Kas):** *"Susan sensörü, sensörün gönderdiği son ölçümün olay
  saatini bütün sensörlerdeki en yeni olay saatiyle karşılaştırarak buluyorum; çünkü sensör sustuktan sonra eski ölçümleri iki dakika boyunca
  geç gelmeye devam ediyor ve varış saatine bakmak susmayı iki dakika geç gösteriyordu. İki yöntemi aynı canlı veride yarıştırdım: sensör
  listesiyle yoklama yapan yöntem yedi susmanın yedisini en çok 5,1 saniyede ve yanlış alarmsız yakaladı; Spark'ın durumlu zaman aşımı ise
  üç saniye daha geç kaldı ve hiç veri göndermeyen sensörü göremedi."*
- **Bedeli:** `son_gorulme` sürücü belleğinde → yeniden başlatmada kaybolur; B5'te Delta'ya (`akis_iot_a2`) MERGE edilip başlangıçta geri
  okunacak, B7'de sınanacak. Her yığında 200 sensör yoklanır (küçük). Eşik payı iki koşuda ölçüldü (sağlam en uzun 2,04 ve 2,11 s);
  daha yavaş hızda (`--hiz` düşük) aralıklar büyür → eşik hıza bağlı, raporda "beklenen aralığın katı" olarak da yazılmalı (K-03 notu).
  Kartın 5 s'si: medyan 5,0, en çok 5,1 s — sınırda. Savunma: susma, normal sessizlik (~2 s) geçmeden bilinemez; alarm ondan sonra en geç 1 yığında.
- **Ağ kopması ↔ susma (Z11 satırı):** Susmada olay saatindeki boşluğu geç veri hiç doldurmadı (7/7). Ağ kopmasında boşluk sonradan geç
  veriyle dolar → alarm "döndü" satırıyla kapanır ve aradaki ölçümler gelir. Bu ayrım B8'de (Kafka durdurma) sınanacak.
- **Hoca sorarsa:**
  - *"Neden Spark'ın durum (state) özelliğini kullanmadınız?"* → Kullandık ve yarıştırdık: hiç veri göndermeyen sensörü göremedi, 3 s geç kaldı.
  - *"Kafka çökerse bütün sensörler susmuş görünmez mi?"* → Hayır, "şimdi" de olay saatinden geliyor; veri gelmezse saat de durur.
  - *"4 s nereden?"* → Sağlam 196–197 sensörde en uzun boşluk 2,04–2,11 s; 2,5–4 s arası aynı gecikmeyi veriyor, en geniş payı seçtik.
    **⚠ 2 Ara: bu cevap geçersiz** (tek fazlı benzetimin yapay sonucu) → eşik K-10b ile 3 s; bkz. "Düzeltme (2 Ara)".

### K-15 · Ortak toplu veri = **`--son-gun 2026-11-23` ile sabitlenmiş üretim** (kite 1 seçenek eklendi) — `ÖLÇÜLDÜ` (B5 hazırlık, 28 Kas)
- **Belirti:** C'nin Z10 sayıları bizimkiyle tutmadı: tekrar C'de 6.030, bizde 6.050; boş `sensor_id` C'de 1.193, bizde 1.215; ham boyut C'de 430.607.335,
  bizde 430.604.846 bayt. C'nin örnek satırları bizim veride **hiç yok** (0 satır).
- **Yöntem farkı değil (ölçüldü):** Bizim veride Spark `dropDuplicates()`, Spark metin `distinct`, DuckDB `count(DISTINCT …)` ve `SELECT DISTINCT *`
  dördü de **6.050** buluyor. C'nin geçerlilik kuralıyla karantina bizde de 6.038. Kanıt `kanit/b5/c-veri-farki.txt`.
- **Kök neden:** `araclar/uretici.py` toplu üretimde 14 günü **bugünden geriye** sayıyor (`datetime.now()`). Gün değişince (1) bütün zaman damgaları
  kayıyor, (2) arıza saati takvim tarihinden hesaplanıyor (`_gun_tohumu`), arıza saatine düşen olaylar zar dizisinden fazladan sayı çekiyor
  → o andan sonraki bütün kayıtlar (değerler, tekrarlar, bozuk kayıtlar) farklılaşıyor. "Aynı kod = aynı veri" ancak **aynı gün** üretilirse doğru.
- **Alternatifler:** (a) `--son-gun` seçeneği: kite ~4 satır, varsayılan davranış aynı · (b) Eren'in 14 dosyasını (~410 MB) Drive'dan paylaşmak:
  kit değişmez ama hoca kendi makinesinde aynı veriyi üretemez, dosyanın doğru kopyası olduğunu herkes ayrıca kontrol etmek zorunda ·
  (c) farkı kabul edip "her üye kendi verisi" yazmak: raporda yan yana duran sayılar çelişir, savunulamaz.
- **Seçim: (a), tarih 2026-11-23. Gerekçe cümlesi asistan taslağıdır, Eren kabul etti (28 Kas):** *"Aynı grup kodu farklı günde farklı veri ürettiği
  için üreticiye son günü sabitleyen bir seçenek ekledim. 24 Kas'ta ürettiğim veriyi bu seçenekle yeniden ürettim ve 14 günün 14'ünde sha256
  birebir aynı çıktı. Böylece ekipteki herkes ve hoca tek komutla aynı veriyi elde ediyor."*
- **Neden 23 Kas (24 Kas üretimi):** Verisi en çok karara bağlı üye B (K-09a eşik tablosu, arıza saatleri, sensör oranları). Bu tarihle B'nin
  ölçümleri geçerli kalıyor.
- **Yeni bilgi (28 Kas, A'nın cevabı) ve yeniden değerlendirme:** A da 23 Kas'ta üretmiş (6.030 tekrar) → A ve C aynı veride (son gün 22 Kas),
  farklı olan B. Karar yine de korundu, çünkü toplam iş daha az: 23 Kas'ta kalınca A yalnız Z2 ölçümünü (T1, T2, `iot_esik` henüz
  üretilmemişti), C üç hazır betiği (Z10, Z3, Z6) yeniden çalıştırıyor. 22 Kas'a geçilseydi B'nin 6 analiz betiği, eşik tablosu, enjeksiyon
  deneyi ve defterdeki B3 sayılarının hepsi yeniden üretilecekti. A kabul etti, veriyi yeni komutla üretip "6.050 tekrar" ile doğrulayacak.
- **Doğrulama (ölçüldü, 28 Kas):** Yeniden üretim öncesi veri `s3://islenmis/_yedek/ham_iot_24kas/` altına yedeklendi. Gün başına sıralı satırların
  sha256'sı: **14/14 gün birebir aynı**, üretici yine "6.050 tekrar" yazdı. (Dosya adları `parca-<uuid>` rastgele, içerik aynı.)
- **Bedeli:** Kit dosyası değişti → hoca kiti güncellerse bu 4 satır yeniden uygulanmalı (README "Kitten farklarımız" tablosunda). C'nin Z10/Z3/Z6
  sayıları birkaç kayıt değişecek (oranlar aynı, ~%0,2).
- **Hoca sorarsa:**
  - *"Kitin üreticisini neden değiştirdiniz?"* → Varsayılanı değiştirmedik, yalnızca tarih sabitleme seçeneği ekledik. Ekipte iki üye farklı günlerde
    üretince sayılar tutmamıştı. Eski veriyle birebir aynı olduğunu sha256 ile gösterdik.
  - *"Raporunuzdaki sayıları ben de üretebilir miyim?"* → Evet: README'deki tek komutla, hangi gün çalıştırırsanız çalıştırın.
  - *"İki kişi aynı veride, siz farklıydınız; neden sizinkini seçtiniz?"* → Toplam yeniden çalıştırma işi en az bu seçenekte: A ve C'nin
    işleri tek komutluk betikler, bizim ise veriye bağlı ölçüm zincirimiz uzundu. Seçimi bu karşılaştırmayla yaptık.

### K-16 · Akış çıktılarına (`akis_iot_a1`, `akis_iot_a2`) **`bolge` sütunu** eklenir; `model` eklenmez — `KARAR` (B5 hazırlık, 28 Kas)
- **Bağlam:** C'nin panosu uyarı tablolarında bölge ve model gösteriyor, bölgeye göre süzüyor. Sözleşmedeki (ORTAK §6.3) A1/A2 satırında yalnızca
  `anahtar` (= sensor_id) var → pano bölge süzgecinde boş liste döner.
- **Alternatifler:** (a) B `bolge` ekler · (b) C her satırı kendi `sensor_ozet` tablosuyla eşleştirir · (c) B hem `bolge` hem `model` ekler.
- **Seçim: (a) `bolge` evet, `model` hayır. Gerekçe cümlesi asistan taslağıdır, Eren kabul etti (28 Kas):** *"A1 eşiği zaten bölge × saat
  bazında olduğu için akış işi her ölçümün bölgesini biliyor (`sensorler.csv` ile eşleştiriyor), yani `bolge` bizim için bedava ve tabloyu kendi
  başına okunur kılıyor. Model ise kararda kullanılmayan bir boyut bilgisi; onu servis katmanının (C) eklemesi doğru, yoksa aynı bilgiyi iki
  yerde tutmuş oluruz."*
- **Sözleşme etkisi:** Sütun **eklenir**, mevcut sütunlar değişmez → geriye uyumlu. ORTAK §6.3'e yazılacak, C'ye bildirilecek.
- **Hoca sorarsa:** *"Model bilgisi neden akış çıktısında yok?"* → Akış kararı modele bakmıyor. Boyut bilgisini servis katmanında eşleştirmek,
  sensörün modeli değişirse tek yerden düzeltmeyi sağlar.

### Düzeltme (28 Kas) · Eşik stub'ında tekrar ayıklama yanlış sütunlarla yapılıyordu (K-09a'yı etkiler, sonucu değiştirmedi)
- **Hata:** `is/akis/esik_stub.py`, `DISTINCT`'i sütunları (bölge, saat, değerler) seçtikten **sonra** uyguluyordu. Bu, gerçek tekrarlarla birlikte
  **farklı sensör/zamandan gelip aynı bölge-saat-değerlere sahip** ölçümleri de siliyordu.
- **Ölçülen etkisi:** 2.992.738 yerine 2.988.042 satır (4.696 gerçek ölçüm yanlışlıkla atılmıştı). 168 bölge×saat hücresinin medyan ve dss'si:
  sıcaklıkta 12 hücre değişti (medyan en çok 0,01; dss en çok %1,49), nemde 2 hücre (medyan 0,1), titreşimde 8 hücre (dss en çok %3,03).
  **Sıcaklık anomalisi sayısı değişmedi: 11.926 → 11.926.**
- **Düzeltme:** Tekrar artık tüm ham satır üzerinden ayıklanıyor (`SELECT DISTINCT *`, sonra projeksiyon). Stub yeniden yazıldı (504 satır).
  Diğer B3 betikleri `sensor_id` + zaman dahil ayıkladığı için etkilenmedi (kontrol edildi).
- **Hoca sorarsa:** *"Eşiklerinizde hata çıktı mı?"* → Evet, bir tane. Bulduk, etkisini ölçtük, sonuç değişmedi; defterde duruyor.

### K-11b · `akis_iot_a1` satırı = **10 dk toplamı + en kötü dakika birlikte** (iki sorgu, bir tablo) — `ÖLÇÜLDÜ` (B5, 30 Kas · `k11b`)
- **Bağlam:** Tespit 1 dk kayan pencereyle (K-09e), rapor 10 dk pencereyle. Kayan pencereler günde ~1,7 milyon satır üretir (200 × 6 × 1.440) —
  panoya bu yazılmaz. Satır = (10 dk rapor penceresi, sensör), günde 28.800. Soru: bu satır hangi sayıları göstersin?
- **Alternatifler:** (a) en kötü dakika (o 10 dk'daki en yüksek 1 dk oranı ve onun sayıları) · (b) 10 dk toplamı (o 10 dk'daki bütün ölçümler) ·
  (c) yalnız alarm satırları · (3) a + b birlikte. Alarm (`esik_asildi`) hepsinde aynı 1 dk kuralından gelir; fark yalnız gösterilen sayıda.
- **Ölçüm (`kanit/b5/k11b-sonuc-k11b.txt`, `is/olcum/b5_k11b_satir.py`):** enjeksiyon koşusu `k11b` (3,1 M mesaj, 2 atak × 10 sensör), aynı
  veride iki tanım çevrimdışı hesaplandı; 600 sensör-pencere (20 alarmlı, 580 sağlam).

  | | (a) en kötü dakika | (b) 10 dk toplamı |
  |---|---|---|
  | Alarm satırları (20) | %33,6 – %43,5 | %5,08 – %8,98 |
  | Sağlam satırlar (580): medyan / en çok | %0,82 / **%4,08** | %0,29 / **%0,56** |
  | Alarm var, satırdaki sayı kuralı geçmiyor | 0 | 0 |
  | **Alarm yok, satır %1'in üstünü gösteriyor** | **138 / 580 (%24)** | **0** |
  | Ayrım (alarm en küçük ÷ sağlam en büyük) | 8,2 kat | 9,2 kat |

  (a)'nın sorunu: kural "oran > %1 **ve** ≥ 15 sıçrama"; sağlam sensör bir dakikada en çok 10 sıçrama yapıyor ama az ölçümlü dakikada oranı
  %4'e çıkabiliyor → panoda "%4 ama alarm yok" görünür. Koşu başındaki yarım pencerede bir sağlam satır %50 gösterdi (2 ölçümden 1).
- **Seçim (Eren, 30 Kas): (3).** Satır: `deger` = 10 dk sıçrama oranı, `olcum_sayisi` / `anomali_sayisi` = 10 dk toplamı, `esik_asildi` = 1 dk
  kuralı o 10 dk'da en az bir kez tetiklendi, `en_kotu_dk_oran` / `_bas` / `_olcum` / `_anomali` = alarmın çıktığı (yoksa en kötü) dakika.
- **Gerekçe (Eren, 30 Kas):** *"Tablodaki her satır bir sensörün 10 dakikasını anlatıyor ve iki sayı taşıyor: o 10 dakikanın
  toplam sıçrama oranı ve alarmın çıktığı en kötü dakika. İkisini aynı veride karşılaştırdım: yalnız en kötü dakikayı yazınca sağlam sensörlerin
  satırlarının dörtte biri, alarm olmadığı hâlde %1'in üstünde görünüyordu; 10 dakikalık toplamda sağlam sensörler en çok %0,56'da kaldı,
  alarmlı satırlar en az %5,08 oldu. Toplam panoyu doğru okutuyor, en kötü dakika da alarmın nedenini gösteriyor; bu yüzden ikisini birlikte
  tutuyorum."*
- **Nasıl uygulandı:** A1'de iki akış sorgusu — `alarm` (1 dk kayan, K-09e; en kötü dakika + `esik_asildi`) ve `sayim` (10 dk sabit pencere;
  toplam). İkisi de aynı tabloya `foreachBatch` + MERGE ile, anahtar (pencere_bas, anahtar). Aynı tabloya eşzamanlı iki MERGE Delta'da çakışır
  → yazmalar sürücüde bir kilitle sıraya girer; yığının hesabı kilitten önce biter. Kayan pencereler üst üste bindiği için 10 dk toplamı
  onlardan toplanamaz; ayrı sorgu bu yüzden. İki sorgunun ayrı checkpoint'i var → yeniden başlatmada Spark iki durumu da geri yükler.
  update kipi her yığında pencerenin **o ana kadarki tam** değerini verir → MERGE "değiştir" yapar (toplamaz) → aynı yığın iki kez işlense
  de sonuç aynı (B7 için önemli).
- **Doğrulama (duman testi, aynı `k11b` verisi):** Delta tablosundaki değerler çevrimdışı hesapla birebir aynı (ör. sensor-050 10:30: %5,142 ·
  314/6.106 · en kötü dakika %34,80 · 301/865); 20 alarm satırı; hiçbir satırda boş sütun yok.
- **Bedeli:** Kafka iki kez okunur ve ayrıştırılır (iki sorgu); durum: 200 sensör × birkaç açık 10 dk pencere (küçük). Yığın süresine
  etkisi K-11a'da ölçülüyor. Bir hata bulundu ve düzeltildi: yol tabanlı `CREATE TABLE IF NOT EXISTS` boş kalmış S3 klasörünü "tablo var"
  sayıyordu → tablo `mode("ignore")` ile kuruluyor (`_delta_log`'a bakar).
- **Hoca sorarsa:**
  - *"Neden iki ayrı sayı?"* → Biri panoyu doğru okutmak için (10 dk toplamı), biri alarmı açıklamak için (en kötü dakika). Yalnız en kötü
    dakikada sağlam satırların %24'ü eşik üstü görünüyordu; ölçtük.
  - *"Aynı tabloya iki sorgu yazınca çakışmıyor mu?"* → Delta'da eşzamanlı iki MERGE çakışır; yazmaları aynı süreçte kilitle sıraya
    soktuk, hesaplar paralel kalıyor.
  - *"Satırda %5 yazıyor ama alarm var, eşik %1 değil miydi?"* → Eşik 1 dakikalık pencerede; 10 dakikalık oranın %5 olması o 10 dakikada
    bir dakikanın %34'e çıktığını gösteriyor — o da satırda (`en_kotu_dk_oran`).

### K-11c · `akis_iot_a2` satırı = **sensör başına tek satır (anlık durum)**, aynı tablo A2'nin hafızası — `KARAR + DOĞRULANDI` (B5, 30 Kas)
- **Bağlam:** A2'nin `son_gorulme` tablosu sürücü belleğindeydi → iş durunca kayboluyordu (K-10 bedeli). Pano "şu an kim susuyor, ne zamandır" diye soruyor.
- **Alternatifler:** (a) sensör başına tek satır, 200 satır, her yığında MERGE (anlık durum) · (b) her susma olayı ayrı satır (geçmiş kaydı:
  "sustu 10:15:03, döndü 10:20:11").
- **Seçim (Eren, 30 Kas): (a).** Sütunlar: `anahtar`, `bolge`, `son_gorulme`, `esik_asildi` (= şu an susuyor), `deger` (= şimdi − son_gorulme, s),
  `pencere_bas` (= son_gorulme; hiç görülmediyse işin ilk "şimdi"si), `pencere_bit` (= şimdi), `guncellendi`. Sözleşmedeki (ORTAK §6.3) A2 satırıyla uyumlu.
- **Gerekçe (Eren, 30 Kas):** *"A2 tablosunda her sensör tek satır: son görülme zamanı, şu an susuyor mu ve kaç saniyedir
  susuyor. Pano 'şu an hangi sensörler susuyor' sorusunu tek sorguyla cevaplıyor ve aynı tablo işin hafızası oluyor: iş yeniden başlayınca son
  görülmeleri buradan geri okuyor. Denemede ikinci başlatmada 200 sensörün hepsi geri yüklendi ve aynı susma için ikinci alarm çıkmadı. Her
  susmayı ayrı satır yazmak geçmişi gösterirdi ama hafıza için ayrı bir tablo daha gerektirirdi; soru 'şu an susan sensör' olduğu için anlık
  durumu seçtim."*
- **Doğrulama (duman testi, `k11b` verisi, iki ardışık koşu):** 1. koşu 200 satır yazdı (1 susan: sensor-171, 168 s); 2. koşu başında
  "↺ geri okundu: 200 sensörün son görülmesi, 1 susan" → aynı susma için yeni alarm 0.
- **Bedeli:** Geçmiş susmalar tabloda yok (yalnız iş günlüğünde / `--alarm-kayit` CSV'de). Gerekirse (b) bu tablonun üstüne eklenebilir.
  Her yığında 200 satır MERGE (küçük; süresi K-11a'da).
- **Hoca sorarsa:** *"İş çökerse susan sensörü unutur mu?"* → Hayır; hafıza Delta tablosunda, başlarken geri okunuyor. Ölçtük (200/200,
  tekrar alarm 0). B7'de çökme deneyiyle de sınanacak.

### K-12 · Tekrar ayıklama = **ham mesajın parmak izi** (`xxhash64(value)` + `olay_zamani`, `dropDuplicates` + watermark) — `ÖLÇÜLDÜ` (B5, 30 Kas · `k11a-merge`)
- **Bağlam:** Üretici mesajların ~%0,2'sini iki kez gönderiyor (B1); idempotent üretici bunu önlemiyor (uygulama iki ayrı `send`). Mesajda olay
  kimliği yok. B4: (sensor_id, olay_zamani) tekil değil.
- **Ölçüm (`kanit/b5/k12-sonuc-k11a-merge.txt`, `is/olcum/b5_k12_tekrar.py`; 1.172.170 mesaj, `--hiz 2000`, 10 dk):**

  | Anahtar | Atılan | Not |
  |---|---|---|
  | (i) ham mesaj (value baytları) | 2.351 (%0,201) | kalan **1.169.819 = üreticinin "gönderildi" sayısı**, birebir |
  | (ii) ayrıştırılmış bütün alanlar | 2.351 | (i) ile aynı |
  | (iii) (sensor_id, olay_zamani) | 130.497 (%11,1) | **128.146 gerçek ölçümü** yanlışlıkla atar |

  Tekrar çiftleri: 2.351'in hepsi aynı bölümde, **ardışık ofsette**, CreateTime farkı en çok **1 ms** → ayıklama durumunu kısa süre tutmak yeter.
  A1'e etkisi: sıçrama 3.459 → 3.454, oran farkı 0,0002 puan (alarm kararı değişmiyor); ölçüm sayıları ayıklanmazsa %0,2 şişik kalır.
- **Alternatifler:** (1) ayıklama yok · (2) ham mesajın 8 baytlık özeti + olay_zamani · (3) ham mesajın tamamı + olay_zamani · (iii) elendi (ölçümle).
- **Seçim (Eren, 30 Kas): (2).** A1'de `isaretli.dropDuplicates(["parmak_izi", "olay_zamani"])`, watermark (o gün 2 dk; K-13'te 2,5 dk oldu) geçince durum
  silinir. A2'de ayıklama yok: A2 sensör başına en büyük olay saatini tutuyor, tekrar sonucu değiştirmez.
- **Gerekçe (Eren, 30 Kas):** *"Mesajlarda olay kimliği olmadığı için tekrarı mesajın kendisinden tanıyorum: her mesajın
  8 baytlık özetini ve olay saatini anahtar yaptım. Ölçümde bu yöntem 2.351 tekrarı attı ve geriye üreticinin gönderdiği sayının tam kendisi
  kaldı. Sensör ve zamanı anahtar yapsaydım aynı milisaniyedeki farklı ölçümler yüzünden gerçek ölçümlerin %11'ini atacaktım. Tekrarlar
  hemen arka arkaya, en çok 1 ms arayla geldiği için watermark süresi kadar hatırlamak fazlasıyla yetiyor; mesajın tamamı yerine özetini
  tutmak da 1 GB'lık sürücü belleğini koruyor."*
- **Doğrulama (duman testi, aynı veri):** akışta tabloya yazılan toplam ölçüm 1.169.357, sıçrama 3.454 → çevrimdışı ayıklanmış sayıyla birebir.
- **Bedeli:** Durum = watermark süresince görülen mesaj başına ~16 bayt anahtar (2 dk × 2.000/s ≈ 240 bin anahtar, sorgu başına); A1'in üç
  sorgusu da ayrı tutar. Bellek ve yığın süresine etkisi doğrulama koşusunda (`dog1`) ölçülüyor. 64 bitlik özette iki farklı mesajın çakışma
  olasılığı ~240 bin² / 2⁶⁵ ≈ 10⁻⁹ (hesap). Watermark'tan geç gelen tekrar yakalanamaz — ama o mesaj zaten geç olduğu için pencereden atılır.
- **Hoca sorarsa:**
  - *"Idempotent üretici açıkken neden tekrar var, neden Spark'ta ayıklıyorsunuz?"* → Idempotent üretici yalnızca ağ kaynaklı yeniden
    denemeyi önler; uygulama aynı olayı iki kez gönderirse Kafka iki ayrı mesaj görür. Tekrarlar ardışık ofsette ayrı mesaj olarak duruyor.
  - *"Neden sensör + zaman değil?"* → Ölçtük: %11 gerçek ölçüm giderdi.
  - *"Hash çakışırsa?"* → Olasılık milyarda bir mertebesinde; çakışsa bile bir ölçüm eksik sayılır, alarm kararına etkisi yok.

### K-11a · Yazma biçimi = **hızlı yol / kayıt yolu ayrımı** (uyarı 2 s'de konsola; tablo 30 s'de bir Delta MERGE) — `ÖLÇÜLDÜ` (B5, 30 Kas · `k11a-*`, `dog1`)
- **Bağlam:** İlk tasarımda her 2 s'lik yığın önce uyarıyı basıyor, sonra tabloya MERGE ediyordu. Soru: tabloya yazmak uyarıyı geciktiriyor mu?
- **Ölçüm 1 — her yığında yazma (`kanit/b5/k11a-sonuc.txt`; aynı yük `--hiz 2000`, 10'ar dk):**

  | | yazmasız | append her yığında | MERGE her yığında |
  |---|---|---|---|
  | yığın süresi medyan / en çok | **1,2 / 3,5 s** | 16,0 / 19,7 s | 17,3 / 18,3 s |
  | 2 s'yi aşan yığın | %2 | %100 | %100 |

  Fark MERGE↔append değil, Delta'ya yazmanın kendisi. Tanı (`kanit/b5/delta-yazma-tani.txt`): akış dışında tek başına 200 satırlık MERGE
  1,0–1,3 s → kusursuz ayarla bile her 2 s'lik yığına iki tablo için ≥ 2 s eklenir; A2'nin ~5 s'lik gecikmesine ≥ 1 s eklenir.
- **Alternatifler:** (1) hızlı yol / kayıt yolu ayrımı · (2) tek yol, Delta yazmasını hızlandır (bellek, tek dosya) · (3) her yığında yaz, uyarı
  15–35 s'ye çıksın. (2) ayrıca denenmedi: tanı ölçümü en iyi hâlinin bile sığmadığını gösteriyor. (3) kartı (5 s) karşılamıyor.
- **Seçim (Eren, 30 Kas): (1).** A1: `alarm` (2 s, yalnız uyarı) + `alarm_tablo` (aynı 1 dk kayan pencere) ve `sayim` (10 dk) → 30 s'de bir
  MERGE, ayrı checkpoint'ler. A2: alarm her yığında; 200 satırlık durum arka planda 30 s'de bir (akışı bekletmeden).
- **Ölçüm 2 — doğrulama `dog1` (25 dk, 2,4 M mesaj; A1 + A2 aynı anda, tablolara yazarken, K-12 ayıklama açık, 2 atak × 10 sensör enjekte):**

  | | Sonuç |
  |---|---|
  | A1 tespit (`kanit/b5/a1-sonuc-dog1.txt`) | **20/20 · en çok 3,56 s · yanlış alarm 0** |
  | A1 alarm yığını | medyan 0,91 s · p95 1,43 s · en çok 2,08 s (%0,2'si 2 s'yi aştı) |
  | A1 tablo yazması (30 s'de bir) | alarm_tablo medyan 13,4 s / en çok 20,0 s · sayım 9,4 / 19,3 s → 30 s'ye sığıyor; pano en çok ~50 s eski |
  | A2 tespit (`kanit/b5/a2-sonuc-dog1.txt`) | **5/5 · yanlış alarm 0** (baştan susan, hiç göndermeyen dahil) · ortadaki 3 susma: 5,2 / 5,2 / **6,3 s** (aşağıda) |
  | A2 yığını / tablo yazması | yığın medyan 0,60 s, en çok 1,03 s · tablo yazması medyan 1,7 s (arka planda) |

- **Gerekçe (Eren, 3 Ara'da onayladı):** *"Uyarıyı ve tabloya yazmayı iki ayrı yola ayırdım. Her iki saniyede tabloya yazınca yığın
  süresi 1,2 saniyeden 17 saniyeye çıkıyordu ve uyarı beş saniyeyi tutamazdı; tek bir yazma, akıştan bağımsız ölçüldüğünde bile bir saniyenin
  üstünde. Ayırınca uyarı yine iki saniyede çıktı, tablo otuz saniyede bir güncellendi: doğrulama koşusunda 20 atağın 20'si en çok 3,56
  saniyede, tablo yazarken ve tekrar ayıklarken yakalandı. Bedeli, panonun en çok yarım dakika geriden gelmesi; uyarının kendisi değil."*
- **Son kontrol (varsayılan ayarlar, `kanit/b5/son-kontrol.txt`):** `akis_iot_a1` (13 sütun) ve `akis_iot_a2` (8 sütun) kuruldu, checkpoint
  `s3a://islenmis/_checkpoint/iot/` altında; A1 350.226 ölçüm (üretici 350.362), A2 200 satır.
- **Bedeli:** Pano ≤ ~50 s eski. A1'in 1 dk kayan penceresi iki kez hesaplanır (durum küçük); Kafka 3 kez okunur. **Küçük dosya:** `dog1`'de
  A1 tablosunda 25 dk'da 699 dosya (ort. 6 KB), 86 sürüm → günde ~40 bin dosya. Uzun koşuda periyodik `OPTIMIZE` + `VACUUM` gerekir (Z4
  ile bağlantı; B8/B9'da ele alınacak). A2 çökerse tablo en çok ~30 s eski kalır → geri okunan son görülme ≤ 30 s geride (B7'de ölçülecek).
- **Hoca sorarsa:**
  - *"Pano neden anlık değil?"* → Uyarı anlık (≤ 3,6 s); pano 30 s'de bir. Her 2 s yazmak uyarıyı 17 s'ye çıkarıyordu, ölçtük.
  - *"Delta yazmasını hızlandırmayı denediniz mi?"* → Akış dışında tek bir küçük MERGE bile 1–1,3 s; 2 s'lik yığına iki tane sığmaz.

### K-11d · A1 ve A2 **ayrı Spark uygulamaları** olarak çalışır — `ÖLÇÜLDÜ` (B5, 30 Kas · `dog1`)
- **Bağlam:** Docker'a 6,6 GiB ayrılmış; tek Spark işi B3'te ~3 GB tutmuştu. A1 (3 sorgu) + A2 birlikte sığar mı, tek uygulamada mı toplanmalı?
- **Ölçüm (`kanit/b5/dog1-bellek.csv`, 10 s'de bir, 106 örnek):** Spark kapsayıcısı (A1 + A2) medyan 4,12, **en çok 4,33 GiB**; Kafka 0,83,
  S3 0,48, araçlar 0,15 → kit toplamı en çok **5,61 / 6,62 GiB** (~1 GiB pay). CPU en çok %1.358 (16 çekirdekte).
- **Seçim:** ayrı uygulamalar (B5 kapanışında Eren "kalan işleri halledelim" dedi; açık seçim sorulmadı → **önerinin uygulandığı not edildi**,
  itiraz gelirse değişir). Neden: biri çökerse diğeri etkilenmez, ayrı yeniden başlatılır (B7); ölçüm ikisinin birlikte sığdığını gösteriyor.
- **Alternatifler (4 Ara'da yazıldı):** (1) **ayrı uygulamalar** · (2) tek uygulama, dört sorgu (bir JVM; ~1 GiB az bellek, ama bir sorgunun
  hatası ya da `kill` hepsini durdurur; A2'nin 1 s'lik yığınları A1'in 2 s'lik yığınlarıyla aynı yürütücüleri paylaşır).
  B7'de ikisi ayrı ayrı öldürülüp yeniden başlatıldı (K-14); B8'de Kafka kesintisinde ikisi bağımsız düşüp kalktı (k17f).
- **Gerekçe (Eren, 4 Ara):** *"A1 ile A2'yi iki ayrı Spark işi olarak çalıştırdım. Birlikte en çok 4,3 GiB tuttular,
  kitin 6,6 GiB'ına sığdılar. Ayrı olmalarının faydası şu: biri çökerse ya da yeniden başlatılırsa diğeri etkilenmiyor. Bedeli bir JVM'lik,
  yaklaşık 1 GiB fazla bellek."*
- **Bedeli:** İki JVM (~1 GiB ek). Pay 1 GiB → B8'in tepe yük denemesinde bellek ilk sınır olabilir; orada ölçülecek.

### Düzeltme (30 Kas) · K-10'un "en çok 5,1 s" iddiası: `dog1`'de bir susma **6,3 s**'de yakalandı — tasarımın kendi tavanı ~7 s
- **Ne oldu:** `dog1`'de ortadaki 3 susmanın gecikmesi 5,2 / 5,2 / 6,3 s (B4 `yaris1`'de 7 susma, en çok 5,1 s).
- **Kök neden (ölçüldü, `kanit/b4/a2-alarmlar.csv`):** gecikme = (eşik aşıldığında görülen şimdi − son ölçüm) + işleme payı. İşleme payı `dog1`'de
  1,04–1,16 s, `yaris1`'de 0,69–1,07 s → **yeni tasarım (tablo yazma, A1 aynı anda) A2'yi yavaşlatmadı.** Fark ilk terimde: 4,16 / 4,16 /
  **5,25 s** — susma 2 s'lik yığının kötü anına düşünce eşik (4 s) aşıldıktan sonra bir sonraki yığına kadar 0–2 s bekleniyor.
  K-10 tasarımının tavanı ≈ eşik 4 + yığın 2 + işleme ~1 ≈ **7 s**; B4'teki 7 susma şansla alt tarafa düşmüştü.
- **Etki:** Kartın 5 s şartı A2'de her susmada tutmuyor. Raporda "en çok 5,1 s" yazılmayacak; "4,5–6,3 s (10 susma), tasarım tavanı ~7 s".
- **Yapılacak (B6'nın ilk işi, K-10b):** A2 `--trigger 1` ve/veya `--esik-s 3` (B4 benzetimi: sağlam en uzun sessizlik 2,04–2,11 s) → aynı
  yöntemle canlı ölçüm; hedef tavan ≤ 5 s ve yanlış alarm 0.
- **Hoca sorarsa:** *"Susan sensör 5 saniyede yakalanıyor mu?"* → Çoğunlukla; en kötü ölçülen 6,3 s. Nedenini ayrıştırdık (yığın sınırı), çözümü ölçtük/ölçüyoruz (K-10b).
- **Kapandı (2 Ara):** K-10b ile eşik 3 s, yığın 1 s → koşu ortası susmalar 4,2–4,4 s (aşağıda).

### K-10b · A2 = **eşik 3 s, yoklama (yığın) 1 s** (eski: 4 s / 2 s) — `ÖLÇÜLDÜ` (B6, 2 Ara · benzetim 220 senaryo + canlı `k10b1`, `k10b2`)
- **Bağlam:** `dog1`'de bir susma 6,3 s'de yakalandı (yukarıdaki "Düzeltme (30 Kas)"). Kartın şartı 5 s.
- **Gecikmenin üç parçası:** gecikme ≈ **eşik E** + **bir sonraki yoklamaya kadar bekleme (0…T)** + **işleme payı** (yığının sürmesi; ölçülen 0,7–1,2 s).
  E = 4, T = 2 ile tavan ≈ 4 + 2 + 1 ≈ 7 s → 6,3 s şans değil tasarımın kendisi.
- **Benzetim (`is/olcum/b6_k10b_benzetim.py` → `kanit/b6/k10b-benzetim.txt`):** kayıtlı 3 koşu (b4, yaris1, dog1; 11 susma) yoklama anı 20 farklı
  fazda kaydırılarak yeniden oynatıldı (220 senaryo). Yanlış alarm hepsinde 0; sağlam sensörde görülen en uzun sessizlik **2,15 s**.

  | T / E | benzetim en kötü | + işleme 1,1 s (tahmin) | ≤ 5 s oranı (tahmin) |
  |---|---|---|---|
  | 2 / 4 (eski) | 6,16 s | 7,3 s | %5 |
  | 1 / 4 | 5,16 s | 6,3 s | %9 |
  | 2 / 3 | 5,06 s | 6,2 s | %50 |
  | **1 / 3** | 4,11 s | 5,2 s | %92 |
  | 0,5 / 3 | 3,61 s | 4,7 s | %100 |

  E = 2,5 ile 3 birebir aynı, 3,5 ile 4 de aynı: üretici ölçümleri ~1 s'lik paketlerle damgaladığı için "şimdi" 1 s adımlarla ilerliyor.
- **Canlı (dog1 ile aynı düzen: A1 + A2 birlikte, tablolara yazarken, A1'e enjeksiyon; `is/olcum/b6_k10b_deneyi.sh`):**

  | | dog1 (2 / 4) | **k10b1 (1 / 3)** | k10b2 (0,5 / 3) |
  |---|---|---|---|
  | A2 koşu ortası susma (en az / medyan / en çok) | 4,5 / 5,0 / 6,3 s | **4,2 / 4,3 / 4,4 s** | 3,1 / 3,4 / 3,5 s |
  | yakalanan · yanlış alarm | 5/5 · 0 | 6/6 · 0 | 6/6 · 0 |
  | A2 yığın medyan / p95 | 606 / 751 ms | 670 / 893 ms | 781 / 1001 ms |
  | A1 yığın medyan / p95 · 2 s'yi aşan | 914 / 1439 ms · %0,3 | 1322 / 2159 ms · **%9** | 1397 / 2559 ms · **%19** |
  | A1 enjeksiyon | 20/20 ≤ 3,56 s | 20/20 ≤ 3,51 s | 20/20 ≤ 3,30 s |
  | Spark bellek tepe | 4,33 GiB | 4,46 GiB | 4,64 GiB |

  Kanıt: `kanit/b6/a2-sonuc-k10b{1,2}.txt`, `a1-sonuc-k10b{1,2}.txt`, `k10b-yiginlar.csv`, `k10b{1,2}-bellek.csv`.
- **Seçim (Eren, 2 Ara): T = 1 s, E = 3 s. Gerekçe (Eren, 2 Ara):** *"Susan sensör alarmının gecikmesini eşik, bir sonraki yoklamaya kadar
  bekleme ve işleme süresi olarak üçe ayırdım. Eşiği 4 saniyeden 3 saniyeye indirdim: sağlam sensörlerde en uzun sessizlik 2,15 saniye, üretici de
  ölçümleri bir saniyelik adımlarla damgaladığı için 4 saniye bize fazladan bir saniyeye mal oluyordu. Yoklamayı 2 saniyeden 1 saniyeye indirdim.
  Canlı ölçümde koşu ortasındaki susmalar en çok 4,4 saniyede ve yanlış alarmsız yakalandı. Yarım saniyelik yoklama bir saniye daha kazandırıyordu,
  ama A1'in 2 saniyeyi aşan yığınlarını iki katına çıkardı; tepe yükte bu payı korumak istedim."*
- **Bedeli:** Eşik payı 0,85 s (3 − 2,15); daha yavaş üretim hızında sağlam sessizlik uzar → eşik hıza bağlı (K-10 notu geçerli).
  A2 iki kat sık yokluyor → A1'in 2 s'yi aşan yığınları %0,3 → %9 (uyarılar yine ≤ 3,51 s). B8 tepe yükte ilk izlenecek yer bu.
  Koşu **başında** zaten susan sensörler (hiç göndermeyen dahil) koşu başından 5,4 s'de bulundu (dog1'de 6,4 s): işin açılışına özgü, tek seferlik.
- **Hoca sorarsa:**
  - *"5 s'yi tutuyor musunuz?"* → Evet: koşu ortasındaki susmalar 4,2–4,4 s. Eski ayarda tavan 7 s idi; gecikmeyi üç parçaya ayırıp ikisini küçülttük.
  - *"Neden yarım saniye değil?"* → Ölçtük: 1 s daha kazandırıyor ama aynı Spark'taki A1'i yavaşlatıyor (%19 taşan yığın). 5 s zaten tutuyor.
  - *"3 s yanlış alarm çıkarmaz mı?"* → 220 benzetim senaryosu ve 2 canlı koşuda 0. Sağlam en uzun sessizlik 2,15 s.

### Düzeltme (2 Ara) · K-10'un 3. alt kararı: "2,5–4 s aynı gecikmeyi verdi, 4 s'yi bedavaya aldık" — yapay bulgu
- **Ne oldu:** B4 benzetimi (`b4_esik_benzetim.py`) yoklama ızgarasını koşunun ilk mesajına sabitliyordu. Üretici susmaları tam saniyeye (…:59,9)
  koyduğu için her susma ızgaranın hep aynı anına düştü → 2,5 / 3 / 4 s aynı gecikmeyi verdi. Faz taranınca (K-10b benzetimi) 4 s, 3 s'ye göre
  her zaman **1 s daha geç**.
- **Etki:** K-10'daki "Hoca sorarsa: 4 s nereden?" cevabı geçersiz; eşik K-10b ile 3 s oldu. K-10'un 1. ve 2. alt kararı (olay saati, şimdi =
  en yeni olay saati) ve yöntem seçimi etkilenmez.
- **Ders:** Zamanlamaya bağlı benzetimde başlangıç anı (faz) taranmalı; tek faz rastlantıyı kural gibi gösterebilir.

### K-13 · Watermark = **2,5 dk** (eski geçici: 2 dk) — `ÖLÇÜLDÜ` (B6, 2–3 Ara · kayıt + yeniden oynatma `k13a`)
- **Soru:** Geç gelen ölçümü Spark ne kadar beklesin? Watermark = "şimdiye kadar görülen en yeni olay saati − W". Bunun gerisinde kalan
  ölçüm atılır (A1'de tekrar ayıklama adımı atar). Kısa W → kayıp; uzun W → daha çok durum belleği. A1 update kipinde çalıştığı için W
  **uyarıyı geciktirmez** (pencere her yığında güncellenir), yalnız belleği büyütür.
- **Deney (`is/olcum/b6_k13_deneyi.sh`, analiz `b6_k13_analiz.py`):** üretici 15 dk, 2000 msg/s, **geç oranı 0,3** (kartın %15'inin iki katı —
  zor durum) Kafka'ya yazdı. Aynı kayıt A1'e her W için **yeniden oynatıldı** (`--oynat-hiz 2000`: yığın boyu canlıdaki gibi; uyarı sorgusu
  2 s = 4.000 mesaj, tablo sorgusu 30 s = 60.000 mesaj). Herkes birebir aynı veriyi gördüğü için fark yalnız W'den.
- **Gerçek gecikme (Kafka dökümü):** 1.754.528 ölçümün %29,99'u geç; gecikme 30,0 … **120,0 s** (medyan 75 s). 2 dk'yı aşan yok.
- **Sonuç (`kanit/b6/k13-sonuc-k13a.txt`, yığın verisi `k13-durum.csv`):**

  | W | uyarı yolu kayıp (Spark sayacı) | tablo yolu kayıp (Σ ölçüm ↔ ref 60 dk) | durum belleği uyarı / tablo | yığın ms medyan uyarı / tablo |
  |---|---|---|---|---|
  | 30 s | %29,31 | %14,08 | 11 / 25 MB | 824 / 8597 |
  | 1 dk | %19,63 | %4,80 | 20 / 38 MB | 884 / 9037 |
  | 90 s | %9,72 | %0,034 | 32 / 60 MB | 951 / 9066 |
  | 2 dk (eski) | **%0,265** | %0 | 51 / 73 MB | 924 / 9146 |
  | **2,5 dk** | **%0** | **%0** | **60 / 74 MB** | 970 / 8490 |
  | 3 dk | %0 | %0 | 71 / 125 MB | 947 / 9178 |

  - Uyarı yolu basit modele uyuyor: kayıp ≈ P(gecikme > W) (30 s → %30, 1 dk → %20, 90 s → %10).
  - Tablo yolu daha az kaybeder: 30 s'de bir çalıştığı için geç ölçüm fiilen ~W + 30 s bekleyebiliyor.
  - 2 dk = en büyük gecikmenin tam kendisi, pay sıfır: 119–120 s geciken ölçümler sınırın öbür yanına düşüyor (%0,265 ≈ gecikmesi
    ~119 s'yi aşanlar; > 118 s olanlar %0,67).
  - Çapraz doğrulama: tablo kaybı Spark'ın `numRowsDroppedByWatermark` sayacıyla tutuyor (593 ↔ 593; 84.125 ↔ 84.285; fark A1'in
    sensor_id süzgecinden).
  - ~~Kart oranında (%15) kayıp yaklaşık yarıya iner (tahmin: 2 dk'da ~%0,13)~~ → **ölçüldü (4 Ara, `k13b`, `kanit/b6/k13-sonuc-k13b.txt`),
    tahmin yanlıştı.** Geç oranı 0,15: 1.757.369 mesajın %14,97'si geç, gecikme 30,0 … 120,0 s (medyan 75 s). Aynı yöntem:

    | W | uyarı yolu kayıp (Spark sayacı) | tablo yolu kayıp | durum belleği uyarı / tablo |
    |---|---|---|---|
    | 90 s | %4,638 (81.539) | %0,001 (18) | 37 / 70 MB |
    | 2 dk | **%0,003 (57)** | %0 | 57 / 78 MB |
    | **2,5 dk** | **%0** | **%0** | 65 / 81 MB |

    Kart oranında 2 dk bile kayıp sınırının (%0,1) altında kalıyor; 0,3 oranında %0,265 idi. Kaybın oranla doğrusal değil çok daha hızlı
    düşmesinin nedeni ölçülmedi (yorum: sınırdaki 119–120 s'lik ölçümün watermark'ı geçip geçmemesi, o an gelen en yeni olay saatine bağlı).
    Karar değişmez: 2,5 dk iki oranda da kayıp 0 veriyor; 2 dk'nın payı yok.
- **Seçim (Eren, 3 Ara): W = 2,5 dk. Gerekçe (Eren, 3 Ara):** *"Watermark'ı 2,5 dakika seçtim. Kartta geç ölçümler en çok 2 dakika gecikiyor,
  ölçümde de en büyük gecikme tam 120 saniye çıktı. Aynı 15 dakikalık kaydı farklı watermark'larla yeniden oynattım. 2 dakikada tabloya yazan
  sorgu hiçbir şey kaybetmedi ama uyarı sorgusu ölçümlerin %0,27'sini attı, çünkü sınırda hiç pay kalmıyordu. 2,5 dakikada iki yolda da kayıp
  sıfır; bedeli birkaç on MB durum belleği, yığın süreleri değişmedi."*
- **Bedeli:** durum belleği uyarı yolunda 51 → 60 MB, tablo yolunda 73 → 74 MB (Spark toplamı 4,46 GiB yanında önemsiz). Pay 30 s: gerçek
  gecikmeler kartı 30 s'den fazla aşarsa kayıp yeniden başlar — bu bir varsayım, kartın "en çok 2 dk" sözüne dayanıyor.
- **Hoca sorarsa:**
  - *"Watermark kaç, kartın hangi sayısından?"* → 2,5 dk: kartın en büyük gecikmesi 2 dk + 30 s pay. Ölçülen en büyük gecikme 120,0 s.
  - *"Kaç olay kaçırdınız?"* → 2,5 dk'da 1.754.528 ölçümde 0 (geç oranı kartın iki katıyken). 2 dk'da 4.646 (%0,265).
  - *"Neden 3 dk değil?"* → Ölçtük: 3 dk ek kayıp kazancı getirmedi, tablo yolunda belleği 74 → 125 MB yaptı.
  - *"Uzun watermark uyarıyı geciktirmez mi?"* → Bizde hayır: update kipi, uyarı ilk yığında çıkıyor; W yalnız belleği etkiliyor.

### K-14 · Teslim garantisi: **tablo = etkide tam bir kez** (checkpoint + MERGE "değiştir"), **konsol uyarısı = en az bir kez** (açılışta tablodan geri okuma ile tekrar daraltıldı) — `ÖLÇÜLDÜ` (B7, 3–4 Ara · `k14a`, `k14b`, `k14c`)
- **Soru:** A1/A2 koşu ortasında çökerse (kill -9) ve aynı checkpoint'ten yeniden başlarsa tabloda ölçüm kaybolur mu, iki kez sayılır mı?
  Spark'ın sırası: yığını işle → **tabloya yaz** → checkpoint'e "bitti" yaz. Arada çökerse yığın yeniden gelir (Spark + Kafka = en az bir kez).
  Çift sayımı önleyen şey yazmanın kendisi olmalı.
- **Deney (`is/olcum/b7_k14_deneyi.sh`, analiz `b7_k14_analiz.py`; Eren, 3 Ara):** Kafka'ya sabit bir kayıt (2.000 msg/s + 2 atak × 10 sensör)
  yazıldı, her koşu bu kaydı **yeniden oynattı** (yığın 60.000 mesaj, sınırlar her koşuda aynı) → öldürülen koşunun tablosu kesintisiz kontrolle
  **satır satır** (`exceptAll`) karşılaştırıldı. Checkpoint S3'te. Öldürmeler: rastgele an · tablo yazması sürerken · yazma bitti, checkpoint
  işlenmeden (`--oldur-yazinca` kancası, en kötü an). Karşıt deney: **korumasız append** (Eren, 3 Ara).
- **Sonuç A1 (`kanit/b7/k14-sonuc-k14a.txt`; 927.438 mesaj):**

  | Koşu (3 × kill -9) | kayıp satır | çift satır | Σ ölçüm | not |
  |---|---|---|---|---|
  | kontrol ↔ **kaynak** (Kafka, A1 süzgeçleri) | — | — | 925.222 = 925.222 | akış kayıpsız |
  | **MERGE** (gerçek sink) | **0** | **0** | birebir | tek iz: +1 Delta sürümü (yığın yeniden MERGE edildi, içerik aynı) |
  | append + `txnAppId/txnVersion` | 0 | 0 | birebir | Delta yeniden gelen yığını atladı (sürüm farkı 0) |
  | **append korumasız** (karşıt) | 0 | **200** | **+179.577 (%19,4)** | yeniden gelen sayım yığını ikinci kez eklendi |

  Öldürmelerden ikisi gerçekten tablo yazmasının ortasına denk geldi (günlük: `sayim#1`, `alarm_tablo#2`). Delta commit'i atomik → yarım yazma
  tabloda görünmedi. Yeniden başlatma → ilk tablo yazması 29–47 s (Spark açılışı + ilk yığın). `k14c` (457.238 ölçüm) tekrarında da 0 / 0.
- **Neden MERGE çift saymıyor:** sayım sorgusu her yığında pencerenin o ana kadarki **tam** sayısını verir; MERGE onu **yerine koyar** (toplamaz).
  Aynı yığın iki kez yazılırsa ikinci yazma aynı değeri tekrar koyar. Alarm MERGE'ü "en kötüsünü tut" → yine aynı sonuç.
- **Konsol uyarısı (hızlı yol):** tabloya yazmaz; "bu sensörü bu 10 dk'da uyardım" listesi bellekteydi → `k14a`'da yeniden başlatmalardan sonra aynı
  atak tekrar basıldı: **20 tekil → 40–50 uyarı**, kaybolan uyarı **0** (en az bir kez).
  - **Alt karar (Eren, 4 Ara): A1 açılışta `akis_iot_a1`'den geri okusun** (A2'deki gibi; son 30 dk'nın `esik_asildi` satırları, duvar saatinden
    ileri tarihli satır yok sayılır). Alternatif: tekrarı bedel olarak kabul (tüketici tekilleştirir).
  - **Ölçüm (`k14c`):** uyarılar tabloya yazıldıktan sonra öldürülünce açılışta 20 çift geri okundu → **20 uyarı, tekrar 0**
    (`kanit/b7/a1-k14c-merge-hedef.log`). Ama 3 öldürmenin 3'ü de uyarıdan sonraki ilk tablo yazmasından **önce** gelince tekrar sürdü (20 → 40):
    tablo ≤ 30 s eski → **uyarıdan sonraki ~30 s içinde çökerse uyarı yine tekrar edebilir**. Kalan sınır bu.
- **Sonuç A2 (`kanit/b7/a2-sonuc-k14b.txt`; canlı, kill -9 → 30 s kapalı → yeniden):** geri okunan "şimdi" öldürme anından **17,6 s** geride
  (tavan 30 s) · kesinti **47 s** (Spark açılışı 16,6 s) · biriken veri tek yığında işlendi, **yanlış alarm 0** · susmakta olan sensor-057 için
  **ikinci alarm yok**, dönüşü doğru · yeniden başlatmadan sonraki susma 4,1 s'de · 4/4 susma doğru.
  **Ölçülmeyen sınır:** kesinti içinde başlayıp yine kesinti içinde biten susma görülmez (A2 sensör başına en büyük olay saatine bakar).
- **Seçim:** sink = MERGE (K-11'de seçilmişti, B7'de ölçümle doğrulandı) · A1 uyarı listesi tablodan geri okunur (Eren, 4 Ara).
- **Güvenlik (4 Ara, otomatik güvenlik incelemesi sonrası):** A2'de "ileri tarihli olay" payı 60 s → **0,5 s** (60 s, 3 s eşikte işe yaramıyordu:
  59 s ileri tek mesaj 200 sensöre yanlış alarm çıkarırdı; pay + sağlam sensörün en uzun sessizliği 2,15 s < 3 s olmalı, kodda zorunlu).
  Süzgeç iki yöntemin ortak girdisinde (bilinmeyen sensör + ileri olay). Duman testi: 68.186 mesajın hiçbiri varış saatinden ileri değil (en büyük
  fark 0,000 s) → gerçek veri atılmıyor. A1 geri okuması yalnız sensör listesindeki anahtarları ve en çok 600 satırı alır. Kalan risk (kabul):
  `tablolar` kovasına yazabilen biri sahte "uyarıldı" satırıyla o 10 dk'nın uyarısını bastırabilir — aynı yetki tabloyu silmeye de yeter; S3 erişim
  denetiminin işi.
- **Gerekçe (Eren, 4 Ara):** *"Teslim garantisini fişi çekerek ölçtüm. A1'i aynı kayıt üzerinde üç kez kill -9 ile öldürdüm: biri rastgele bir anda, biri tabloya
  yazarken, biri de yazma bitip checkpoint işlenmeden önce. Tablo, hiç kesilmeyen koşuyla satır satır aynı çıktı: kayıp sıfır, çift sayım
  sıfır, toplam ölçüm Kafka'daki kaynağa eşit. Bunu sağlayan, MERGE'in sayıyı eklemek yerine üzerine yazması. Aynı deneyi korumasız append ile
  yaptığımda aynı yığın iki kez eklendi ve toplam %19 şişti. Konsol uyarısı ise en az bir kez çalışıyor: kaybolmuyor, ama yeniden başlayınca
  tekrar basılabiliyordu. A1'e de A2'deki gibi tablodan geri okuma ekledim; uyarı tabloya yazıldıktan sonra gelen çökmelerde tekrar sıfıra indi."*
- **Bedeli:** Tablo yolu 30 s'de bir → çökmede en çok ~30 s'lik iş yeniden yapılır ve bu sürede basılan uyarı tekrar edebilir. Kesinti boyunca
  uyarı yok (A1 ~30–47 s, A2 ~47 s). Checkpoint kaybolursa (K-04 earliest) her şey yeniden işlenir — MERGE yine çift saymaz, ama uyarılar yeniden basılır.
- **Hoca sorarsa:**
  - *"Teslim garantiniz ne?"* → Kafka + Spark en az bir kez veriyor; tablo MERGE ile **etkide tam bir kez**: 3 × kill -9'da kayıp 0, çift 0, toplam kaynağa eşit.
  - *"Exactly-once mı?"* → Uçtan uca değil: konsol uyarısı en az bir kez. Tabloya etkisi tam bir kez, çünkü yazma idempotent.
  - *"MERGE olmasa?"* → Ölçtük: korumasız append'te aynı yığın iki kez eklendi, satırları toplayan okur %19 fazla sayardı.
  - *"Yazmanın ortasında ölürse?"* → Delta commit'i atomik: ya hiç ya tam. İki öldürme yazmanın ortasına denk geldi, tabloda iz yok.
  - *"Yeniden başlama ne kadar?"* → A1 ilk tablo yazmasına 29–47 s, A2 ~17 s açılış; A2 hafızası ≤ 30 s eski (ölçülen 17,6 s).

### K-17 · Kafka kesintisi (Z11): **üretici geri basınç + teslim raporu + 500.000 kuyruk · sorgu kendini yeniden başlatır · A2 hat alarmı** — `ÖLÇÜLDÜ` (B8, 4 Ara · `k17a`–`k17f`)
- **Düzen (Eren, 4 Ara):** üretici `--hiz 2000` + A1 + A2 canlı; üretim başladıktan 120 s sonra `docker compose stop kafka` → 20 s / 90 s →
  `start`. Önce kitin üreticisiyle, sonra düzeltilmiş üreticiyle (önce/sonra); 20 s'yi `--acks 0` ile de (K-07'nin B8'e bıraktığı karşılaştırma).
  Konu `--zaman-tipi LogAppendTime` → Kafka zaman damgası = gerçek varış (CreateTime'da üreticinin `produce()` anıdır; kuyrukta bekleyen
  mesaj "zamanında" görünürdü). Betik `is/olcum/b8_kesinti_deneyi.sh`, analiz `b8_kesinti_analiz.py` + `b4_akis_bosluk.py` + `b4_a2_analiz.py`.
- **k17a (20 s, S3A sorunu altında — A1 süreleri geçersiz, bkz. K-18):** üretici çökmedi · Kafka 35,9 s hiç yazmadı (stop → healthy 44,8 s) ·
  68.330 ölçüm üreticinin kuyruğunda bekledi, Kafka dönünce ilk 10 s'de 85.820 mesaj · **kayıp 0** (üretici 583.756 = Kafka 583.756 ayrı ölçüm) ·
  watermark'a takılan 0 (benzetim) · A1/A2 çökmedi, beklediler (kesinti yığını A1 47,6 s, A2 37,2 s) · **A2 kesinti kaynaklı yanlış alarm yok** (1 yanlış alarm koşunun 5. saniyesinde, sensor-152 — kesintiden 2 dk önce, koşu başı kenar etkisi) (A2'nin "şimdi"si olay
  saati; veri gelmeyince ilerlemiyor).
- **ÖNCE (kitin üreticisi, K-18 sonrası; kanıt `kanit/b8/kesinti-<etiket>.txt`, `a2-sonuc-`, `<etiket>-deney.log`):**

  | Koşu | Kafka stop → healthy | Kafka'nın yazmadığı süre | Üretici | Kayıp (üretici − Kafka ayrı ölçüm) | A1 / A2 sorgusu | A2 yanlış alarm |
  |---|---|---|---|---|---|---|
  | k17b · 20 s · acks=all | 44,4 s | 39,1 s | bekletti; 74.157 ölçüm kuyrukta | **0** (583.933) | beklediler, kesinti yığını 35 / 37 s | 0 |
  | k17d · 20 s · **acks=0** (tek koşu) | 45,7 s | 41,9 s | bekletti; 78.895 ölçüm kuyrukta | **1** (583.945 → 583.944) | beklediler | 0 |
  | k17c · 90 s · acks=all | 114,3 s | — (sonra hiç yazılmadı) | **53,5. s'de `BufferError: Queue full` ile ÇÖKTÜ** (librdkafka TERMINATE damgası); kuyruktaki 100.000 mesaj (14,3 MB) kayboldu | ~100.000 mesaj + çökmeden sonraki her şey | **A2 67,7 s, A1 68,7 s'de düştü** (`No resolvable bootstrap urls` — Docker `kafka` adını DNS'ten kaldırıyor), Kafka dönünce **başlamadılar** | 0 — ama hat tümden durunca **hiç alarm yok** |

  - Kuyrukta bekleyenlerin varış gecikmesi medyan 21–25 s, en çok 120 s (bu ölçü varış − olay saati; B6'da Kafka dökümünden ölçülen geç ölçüm gecikmesi 30,0–120,0 s, `kanit/b6/k13-sonuc-k13a.txt` → en büyük değer geç verinin kendi gecikmesidir, kesinti değil). **Watermark'a takılan 0** (her koşu) (benzetim: `b8_kesinti_analiz.py` §5, mesajlar varış sırasıyla, W 150 s; Spark'ın kendi atılan-satır sayacı bu koşularda kaydedilmedi).
  - k17b'de A1 yığını medyan 0,84 s (K-18 öncesi k17a'da 12 s).
  - "Delik" sezgisi (5 s'lik dilim sayımı) yanıltıcı çıktı: tek saniyelik düşüşler kesintiden önce de var (üretici döngüsü ~40 s'de bir saniye
    kayıyor) → kayıp yalnız üretici ↔ Kafka sayımıyla ölçülür.
  - Deney betiği ilk sürümde süreç canlılığına bakıyordu → k17c'de "A1 canlı" dedi ama sorgu düşmüştü (sürücü `--sure` dolana kadar bekliyor);
    betik artık günlükteki "terminated with error" satırına da bakıyor.
- **Kırılma noktaları (k17c, ölçülen):** 53,5 s (üreticinin 100.000'lik kuyruğu doldu) ve 67,7 / 68,7 s (A2 / A1 sorgusu düştü). İkisi de tek düğüm Kafka'da
  "Kafka yeniden başlatma süresi + kesinti" ile aşılıyor: 20 s'lik `stop` bile üretici açısından 39–42 s'lik kesinti (Kafka'nın açılışı ~23 s).
- **Düzeltmeler (Eren, 4 Ara):** (1) üretici: kuyruk dolunca çökme yerine bekle (geri basınç) + her mesajın teslim raporu + kuyruk 500.000
  (hesap, ölçülmedi: 500.000 / 2.004 msg/s ≈ 250 s; 14,26 MB / 100.000 mesaj × 5 ≈ 71 MB · librdkafka'nın varsayılan mesaj zaman aşımı 300 s — belgeden) + kapanışta 60 s bekle ve kalanı yaz; `--eski-davranis` kitin çöken hâlini yeniden üretir ·
  (2) A1/A2: düşen sorgu sürücü içinde 5 s sonra aynı checkpoint'ten yeniden başlar (`is/akis/surekli.py`; K-14'e göre kayıpsız/çiftsiz) ·
  (3) A2: duvar saatine göre 10 s hiç veri yoksa TEK "⛔ veri hattı sessiz" alarmı, dönünce "✅ hat döndü" (sensör alarmı üretilmez).
- **SONRA (düzeltilmiş üretici + A1/A2; aynı düzen):**

  | Koşu | Kafka'nın yazmadığı süre | Üretici (teslim raporu) | Kayıp | A1 / A2 sorgusu | A2 |
  |---|---|---|---|---|---|
  | k17e · 20 s | 39,3 s | 585.243 mesaj onaylandı · hata 0 · kapanışta kalan 0 · kuyruk dolu bekleme 0 | **0** (584.093) | beklediler (kesinti yığını 35 s) | ⛔ hat sessiz +10 s · ✅ döndü 35,3 s · yanlış alarm 0 |
  | k17f · 90 s | 111,0 s | 585.012 onaylandı · hata 0 · kalan 0 · bekleme 0 (kuyruk 500.000 yetti) | **0** (583.844) | A1 3, A2 4 kez düştü; her seferinde **5,1 s** sonra yeniden başladı; Kafka dönünce devam | ⛔ hat sessiz +10 s · ✅ döndü 106,1 s · yanlış alarm 0 · susma 3/3 doğru |

  - k17f: 207.045 ölçüm kuyrukta bekledi (bekleme medyan 60,9 s, en çok 120 s); Kafka dönünce ilk 10 s'de 228.235 mesaj; A1'in o yığını 12,8 s.
    **Watermark'a takılan yine 0 (benzetim).** Yorum: kesinti boyunca yeni veri gelmediği için en büyük olay saati (dolayısıyla watermark) de ilerlemiyor;
    biriken veri geldiğinde watermark hâlâ kesinti öncesindeydi. Kesinti süresi değil, geç verinin kendi gecikmesi (≤ 2 dk) belirleyici.
  - k17f'de sensor-019 **kesinti sırasında gerçekten sustu** (son ölçüm Kafka kapalıyken). A2 bunu Kafka dönünce ilk yığında yakaladı —
    son ölçümden **52,7 s** sonra. Kesinti, gerçek susmanın fark edilmesini de geciktirir; bunu "hat sessiz" alarmı bildirir.
  - Sorgu düşüş nedeni her seferinde `Failed to create new KafkaAdminClient` (ad çözülemiyor); yeniden başlatma döngüsü Kafka dönene
    kadar 5–12 s'de bir denedi.
- **Seçilmeyen alternatifler:** üretici için "yalnız kuyruğu büyüt" (çökme sınırını öteler, kayıp yine sessiz kalır) ve "yalnız geri basınç,
  kuyruk 100.000" (çökme biter ama kuyruk dolduktan sonra — k17c'de 53,5. s — üretici bekler ve ölçüm üretilmez → veri deliği); Spark için dışarıdan kabuk döngüsüyle yeniden başlatma
  (her seferinde Spark açılışı 17–47 s, B7) ve yalnız belgeleme. A2 için "hat alarmı yok, belgele".
- **Bedeli:** 500.000 mesajlık kuyruk ≈ 71 MB bellek (hesap: k17c'de 100.000 mesaj = 14,26 MB, librdkafka'nın kendi sayımı); varsayılan 300 s'den uzun kesintide mesajlar zaman aşımına uğrar (artık sayılıp yazılır, sessiz değil).
  Geri basınçta üretici bekler → sensörün kendi belleği yoksa o süredeki ölçüm üretilmez. Yeniden başlatma döngüsü Kafka gelene kadar günlüğü
  doldurur. Hat alarmı 10 s'den kısa kesintileri bildirmez; hat hiç başlamamışsa (ilk veri gelmeden) alarm yok.
- **Gerekçe (Eren, 4 Ara):** *"Kafka'yı çalışırken kapattım. Yirmi saniyelik kesinti zararsızdı: üretici bekletti,
  hiçbir ölçüm kaybolmadı. Doksan saniyede sistem üç yerden kırıldı: üretici elli dördüncü saniyede çöktü ve yüz bin mesaj kayboldu, Spark
  sorguları altmış sekizinci saniyede düştü ve bir daha kalkmadı, A2 de hiç ses çıkarmadı. Üç düzeltme yaptım ve aynı deneyi tekrarladım:
  doksan saniyelik kesintide kayıp sıfır, sorgular beş saniyede kendini yeniden başlattı, A2 ise iki yüz sensör için alarm vermek yerine tek
  bir 'veri hattı sessiz' uyarısı verdi."*
- **Hoca sorarsa:**
  - *"Kafka çökerse ne olur?"* → Ölçtüm: 20 s'de hiçbir şey kaybolmuyor; 90 s'de kitin üreticisi çöküyordu (100.000 mesaj). Düzeltmeden sonra 90 s'de kayıp 0.
  - *"acks=all ne kattı?"* → Aynı 20 s kesintide acks=0 ile 1 ölçüm sessizce kayboldu, acks=all ile üç koşuda 0 (acks=0 tek koşu; fark küçük ama yön beklenen). Kuyruktaki mesajı ise acks korumaz; onu geri basınç korudu.
  - *"Ağ kopması ile sensör susmasını nasıl ayırıyorsunuz?"* → A2'nin saati olay saati: hat koparsa saat durur, 200 sensör "sustu" denmez;
    duvar saatine bakan ayrı bir hat alarmı "veri hattı sessiz" der. Hat dönünce biriken ölçümler gelir; gerçekten susan sensör yine yakalanır (k17f, sensor-019).
  - *"Neden 60 s'de düşüyor?"* → Docker, durdurulan konteynerin adını DNS'ten kaldırıyor; Spark'ın Kafka yönetici istemcisi adresi çözemeyince sorgu hatayla bitiyor.
    Üretimde Kafka birden çok düğümlü olur, tek düğümün düşmesi hattı durdurmaz (öneri; kitte tek düğüm olduğu için ölçülmedi).
  - *"Yeniden başlayınca çift sayım olmaz mı?"* → Aynı checkpoint'ten devam ediyor; B7'de (K-14) kill -9 ile ölçtük: kayıp 0, çift 0.

### K-18 · Spark S3A: **dizin işaretlerini silme** (`fs.s3a.directory.marker.retention=keep`) — `ÖLÇÜLDÜ` (B8 tanısı, 4 Ara · `kanit/b8/s3a-tani.txt`)
- **Belirti:** k17a'da A1'in uyarı yığınları kesintiden önce de 8–15 s (tetik 2 s) → 5 s uyarı sınırı tutmaz. Canlı gösterimi de vururdu.
- **Tanı (her adım ölçüm):** A1 tek başına 90 s: checkpoint `/tmp` → medyan 0,80 s (CreateTime) / 0,82 s (LogAppendTime) → konu ayarı neden değil.
  Checkpoint S3 → **11,96 s**. B deney artıkları (16.951 nesne) silinince yine **12,10 s** → "birikim" varsayımı çürüdü.
  boto3 ile tek istekler hızlı (2–23 ms). Spark içinden S3A tek iş parçacığı da hızlı (9–29 ms). **8 iş parçacığı eşzamanlı create+rename**
  (durum deposu 8 bölümü aynı anda yazar): işlem başına **511 ms** ↔ keep ile **43 ms**; duvar 5,2 s ↔ 0,23 s.
  SeaweedFS günlüğü: `deleteDirectoryMarker ... context canceled` (15 dk'da ~1.750 satır; keep ile 0).
- **Neden:** S3A (hadoop-aws 3.3.4) her dosya yazışından sonra bütün üst klasörlerin "dizin işareti" nesnesini siler (S3'te gerçek klasör yok;
  boş klasör = `klasor/` adlı boş nesne). Paralel yazmalar aynı üst klasörlere aynı anda silme gönderir → SeaweedFS filer'ında çakışma/iptal →
  S3A bekleyip yeniden dener.
- **Alternatifler:** (1) `keep` — işaretler kalır (zararsız; yalnız 3.3.1 öncesi S3A istemcileri yanlış yorumlayabilir, bizde hepsi 3.3.4) ·
  (2) artıkları silmek — ölçüldü, etkisiz · (3) checkpoint'i yerel diske (`/tmp`) almak — hızlı ama konteyner silinince checkpoint gider
  (K-14'ün teslim garantisi bozulur).
- **Seçim:** (1), `spark-defaults.conf` (ekibin bütün Spark işleri). Sonrası: ek ayar olmadan 8 paralel yazma 45 ms/işlem.
- **Açık soru:** B5–B7'de A1 yığınları 2–3 s idi (k10b1); aynı ayarla bugün neden 12 s olduğu bilinmiyor (SeaweedFS 13 saat önce kill ile
  kapanmıştı). Önceki ölçümlerdeki "2 s'yi aşan yığın %9" (K-10b) kısmen bundan olabilir — ölçülmedi.
- **Gerekçe (Eren, 4 Ara):** *"A1'in iki saniyelik yığınları bir anda on iki saniye sürmeye başladı. Sebebi kodumuz değil, Spark'ın S3 bağlantısıydı: her dosyadan
  sonra üst klasörlerin işaretini silmeye çalışıyor ve sekiz paralel yazma SeaweedFS'te birbirini bekletiyor. Tek ayarla bu silmeyi kapattım;
  işlem başına süre 511 milisaniyeden 43'e, A1'in yığını 12 saniyeden bir saniyenin altına indi. Önce deney artıklarını sildim ama hiçbir şey
  değişmedi, yani sorun birikim değildi."*
- **Hoca sorarsa:** *"Neden yerel diske yazmadınız?"* → Hızlı olurdu ama checkpoint konteynerle birlikte giderdi; B7'deki "kayıp 0 / çift 0" S3'teki
  checkpoint'e dayanıyor. · *"İşaretler kalınca ne olur?"* → S3'te boş `klasor/` nesneleri birikir; listeleme biraz uzar, veri etkilenmez.


### K-19 · Tepe yük (Z11): **ilk kırılan A1'in uyarı süresi** (bellek değil) — `ÖLÇÜLDÜ` (B8, 4 Ara · `k19a`, `k19b`, `k19e`, `k19f`) · **KARAR (Eren, 4 Ara): uyarı yolunda tekrar ayıklama yok (canlı varsayılan)**
- **Düzen (`is/olcum/b8_tepe_deneyi.sh`):**
  - Gerçek iş ayarları: A1 oran kipi, uyarı 2 s, tablo MERGE 30 s; A2 eşik 3 s / yoklama 1 s; checkpoint S3'te, K-18 ayarıyla.
  - Her `--hiz 2000` üreticisi ayrı tohumla aynı 200 sensörü benzetir. Tek Python üreticisi ~3.900/s'de tıkandığı için (B2) tepe yük için birden çok üretici kullanıldı.
  - Arıza enjeksiyonu iki konumda (pencerenin 5. ve 300. s'si) × 10 sensör × 30 s. Koşu başına ~28 dk.
  - Özet `kanit/b8/tepe-ozet.txt` (`is/olcum/b8_tepe_ozet.py`; ilk 15 yığın hariç).
- **Gerçek hız (Kafka'daki mesaj / koşu süresi, `tepe-<etiket>-akis-bosluk.txt`):** k19a 1.896/s · k19b **3.697/s** · k19e 3.695/s.
  k19b kartın tepe yükü (4.000/s) değil, **kartın 1,85 katı**. Raporda "4.000/s" yazılmaz.
- **Sonuç:**

  | | k19a · 1 üretici (1.896/s) | **k19b · 2 üretici (3.697/s)** | **k19e · k19b + uyarı yolunda ayıklama yok (3.695/s)** |
  |---|---|---|---|
  | A1 tespit (20 atak) | 20/20 · en çok 3,84 s · ≤ 5 s 20/20 | 20/20 · **en çok 5,74 s · ≤ 5 s 10/20** (300. s konumu: 10 sensörün hepsi 5,74 s) | 20/20 · **en çok 4,30 s · ≤ 5 s 20/20** |
  | A1 uyarı yığını medyan / p95 / en çok · 2 s'yi aşan | 1.005 / 1.662 / 3.167 ms · %0,8 | 1.733 / 3.785 / 5.611 ms · **%41,2** | 1.153 / 2.170 / 3.311 ms · **%8,4** |
  | A1 tablo yazması medyan (alarm_tablo / sayim; 30 s'de bir) | 6,3 / 4,4 s | 15,5 / 11,5 s (en çok 22,0 s, 30 s'ye sığıyor) | 10,7 / 7,2 s |
  | A2 susma (koşu ortası, en az / medyan / en çok) | 7/7 · 3,9 / 4,1 / 4,1 s | 6/6 · 3,7 / 4,1 / 4,4 s | 6/6 · 3,6 / 4,0 / 4,3 s |
  | A2 yığını medyan · 1 s'yi aşan | 612 ms · %0,7 | 515 ms · %2,1 | 592 ms · %1,6 |
  | A2 yanlış alarm | 0 | 1 (sensor-133, koşunun **6. s**'si, 27,5 s sonra "döndü") | 0 |
  | Spark bellek en çok · kit toplamı en çok | 4,46 · 5,71 GiB | 4,50 · 5,71 GiB | 4,38 · 5,67 GiB |
  | Üretici teslim hatası · kayıp · sorgu düşmesi | 0 · 0 · 0 | 0 · 0 · 0 | 0 · 0 · 0 |

- **Yorum:**
  - Hız iki katına yakın çıkınca bellek değişmedi. Değişen, A1'in uyarı yığınının işlem süresi: medyan 1,0 → 1,73 s.
  - Yığın 2 s'yi aşınca bir sonraki yığın gecikiyor. Atak böyle bir yığına denk gelince tespit 5,74 s oldu.
  - Uyarı yığınında `addBatch` medyanı 747 → 1.272 ms; geri kalan (planlama, durum yazma) 235 → 418 ms.
  - A2 etkilenmedi: kendi yığını kısa, 5 s şartı tuttu.
  - A2'nin yanlış alarmı koşunun ilk saniyelerinde. k17a'da da koşunun 5. s'sinde aynı türden 1 yanlış alarm vardı.
    "Koşu başı etkisi" bir yorumdur, nedeni ölçülmedi. Tepe yükle bağlantısı görünmüyor: k19a'da yok, k19b'de var; tek gözlem.
- **Seçilmeyen gözlem:** k19c (3 üretici) ilk denemede geçersiz. Claude Code arka plan betiğini bellek azlığında 13:31'de durdurdu;
  konteynerde kalan süreçler elle kapatıldı (`tepe-k19c-deney.log`). Eren'in kararıyla yeniden koşuluyor.
- **k19e yorumu:** Aynı hızda (3.695 ↔ 3.697/s) uyarı yolundan ayıklamayı kaldırmak 2 s'yi aşan uyarı yığınını %41,2 → %8,4, en kötü tespiti
  5,74 → 4,30 s yaptı; 20 atağın 20'si yine 5 s içinde. Tablo yazmaları da kısaldı (15,5 → 10,7 s): sorgular aynı yürütücüleri paylaştığı için
  bir sorgunun yükü azalınca ötekiler de rahatlıyor (yorum). Tablo ve sayım ayıklamaya devam ettiği için kayıtlı sayılar değişmedi.
  **Sınır:** her ayar tek koşu, 2 atak konumu × 10 sensör.
- **k19f · 3 üretici, yeni varsayılanla (`kanit/b8/tepe-k19f-*`, Kafka 6.787.391 mesaj / 1.217 s = 5.575/s, kartın 2,79 katı) — İKİNCİ KIRILMA:**
  - A1'in uyarı yığınları 17:51'e kadar çalıştı: 2 s'yi aşan 109 yığın (WARN satırları; en uzun 4,59 s). 1. atak (konum 5) 10/10, en çok 3,92 s.
  - 17:51:31 `sayim` sorgusu "Not enough memory to build and broadcast the table" ile düştü, 5,1 s sonra yeniden başladı; 17:51:53 ilk
    `java.lang.OutOfMemoryError: Java heap space`, 17:52:43 SparkContext durdu → **A1 süreci tümden kapandı** (Spark kapsayıcısı 4,14 → 2,08 GiB).
    Yeniden başlatma döngüsü (K-17) JVM'in içinde olduğu için JVM ölünce çalışmaz.
  - 2. atak (17:55, konum 300): **0/10** — A1 yoktu. A2 ayakta kaldı: 5/5 susma, 3,3 / 3,6 / 4,3 s, yanlış alarm 0, yığını medyan 399 ms.
  - Kit belleği sınır değil (Spark kapsayıcısı en çok 4,41 GiB, kit 5,64 / 6,62 GiB); sınır **A1 sürücüsünün 1 GB heap'i**
    (`spark-defaults.conf`: `spark.driver.memory 1g`, local kipte yürütücü de aynı JVM). Heap'i neyin doldurduğu ölçülmedi (yorum: tablo yolundaki
    iki ayıklama durumu + kayan pencere durumu hızla orantılı büyüyor; HDFS durum deposu bellekte tutuyor).
  - **Sonuç:** sistemin kırılma sırası 1) ~1,85× kartta A1 uyarı süresi (K-19 düzeltmesiyle giderildi), 2) ~2,8× kartta A1'in JVM belleği (süreç ölür).
    Olası çözümler (ölçülmedi): sürücü belleği 1 → 2 GB (kitte ~1 GiB pay var), RocksDB durum deposu (durumu heap dışına alır), A1'i ikiye bölmek.
- **k19d (yarım, 4 Ara):** aynı deneyin ilk denemesi; Docker Desktop 13:43 UTC'de kapandı. Ölçülen tek atakta tespit 3,62 s (k19b'de aynı konum
  4,47 s); hazırdan sonraki aynı 440 s'de 2 s'yi aşan uyarı yığını 22 (k19b 75). k19e ile aynı yönde. Yarım kalan k19c / k19d etiketleri ortak
  kayıtlara satır yazdığı için tam koşular yeni etiketle yapıldı (k19e, k19f).
- **Çözüm adayları (Eren, 4 Ara):**
  - **Ölçüldü (k19e):** uyarı yolunda tekrar ayıklamayı kaldır (`--uyari-tekrar yok`). Gerekçe: K-12'de tekrar
    uyarı kararını değiştirmedi (sıçrama 3.459 ↔ 3.454); tablo yolu ve sayım ayıklamaya devam ediyor.
  - **Bedeli / güvenlik (otomatik güvenlik incelemesi, 4 Ara):** ayıklama kapalıyken aynı anormal mesajı tekrar tekrar basan biri uyarı
    yolunda ≥ 15 sıçramaya daha kolay ulaşır (sahte uyarı). Yorum: Kafka'ya yazabilen biri olay saatini değiştirip 15 *farklı* sahte mesaj da
    basabilir, ayıklama bunu engellemez; asıl kontrol Kafka yazma yetkisi (kitte güvenlik kapalı, README §8). Seçenek açıkken iş açılışta
    uyarı basar; varsayılan yapılırsa raporda bu bedel yazılır.
  - Seçilmeyenler: Spark paralelliği 8 → 16 · A1 trigger 2 → 1 s · düzeltme yok, belgele.
  - **Seçim (Eren, 4 Ara): canlı varsayılan.** `--uyari-tekrar` canlıda `yok`, yeniden oynatmada `ayni` (K-13/K-14 deneyleriyle karşılaştırılabilir
    kalsın; o an k13b koşuyordu). Deney için konan izin listesi kaldırıldı; güvenlik bedeli yukarıda ve raporda. Eski davranış: `--uyari-tekrar ayni`.
    Seçilmeyenler: sınırı belgele (varsayılan değişmez) · yalnız tepe yükte operatörün açtığı seçenek.
  - **Checkpoint (güvenlik incelemesi 4, 4 Ara — gerçek hata, düzeltildi):** ayıklamasız uyarı sorgusunun planı farklı (durum şeması değişti);
    eski kalıcı checkpoint'ten açılırsa iş hata verir ya da yanlış durumla başlar. Uyarı sorgusu artık `…/a1-oran-hamuyari` klasörünü kullanır
    (`--sil-checkpoint` bunu da siler). İlk açılışta bu sorgu konuyu baştan okur (K-04); zaten uyarılmış sensörler tablodan geri okunduğu
    için yeniden basılmaz (K-14). Gösterimden önce `hazirla.sh` checkpoint'i zaten sıfırlıyor. İncelemenin diğer iki bulgusu (varsayılanın
    ayıklamasız olması) Eren'in bedeli bilerek seçtiği karar.
  - **Etki (yorum):** uyarı yolunda geç ölçüm artık ayıklama adımında değil pencere toplamında watermark'a takılır; K-13'ün ölçtüğü kayıp
    sınırı aynı W ile geçerli, ama canlı uyarı yolunda yeniden ölçülmedi. Konsoldaki "oran" ve sıçrama sayısı %0,2 kadar şişik olabilir
    (K-12: 3.459 ↔ 3.454); `esik_asildi` kararı ve tablo değişmez.
  - **Gerekçe (Eren, 4 Ara):** *"Tepe yükte A1'in uyarısı yirmi atağın onunda beş saniyeyi aştı, en kötüsü 5,74 saniye. Sorun bellek değil
    işlem süresiydi. Uyarı yolundan tekrar ayıklamayı kaldırdım, çünkü daha önce ölçmüştüm: tekrarlar uyarı kararını değiştirmiyor. Aynı hızda
    yirmi atağın yirmisi en çok 4,30 saniyede yakalandı; süresine sığmayan yığınlar %41'den %8'e indi. Tabloya yazan yol ayıklamaya devam ettiği
    için kayıtlı sayılar değişmedi. Bedeli, Kafka'ya yazabilen birinin aynı mesajı tekrarlayarak sahte uyarıyı biraz daha kolay tetikleyebilmesi."*

---

## B1 bulguları — Kafka keşfi (24 Kas, `--hiz 20 --sure 60`, kanıt: `kanit/b1/`, `kanit/olcum/B.csv`)

Betik: `is/olcum/b1_kafka_kesif.py` (konsol tüketici dökümünü sayar; üretici koduna bakılmadı).

| # | Bulgu (ölçülen) | Neyi etkiler |
|---|---|---|
| 1 | Mesaj alanları: `olay_zamani` (ISO metin, UTC `Z`), `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim` (sayılar float). **Olay kimliği (olay_id) YOK.** Kafka anahtarı = `sensor_id`. | şema (B3), tekrar ayıklama K-12 |
| 2 | Üretici "1.168 gönderildi", Kafka'da **1.171** mesaj → fark **3** = birebir aynı 3 tekrar | watermark deneyi sayımı (B6) |
| 3 | Tekrarlar **aynı bölümde, ardışık ofsette, aynı CreateTime** ile → üretici **uygulaması iki kez göndermiş**; idempotent üretici açıkken bile Kafka'ya girdi | K-07, K-12 (aşağıda) |
| 4 | **(sensor_id, olay_zamani) benzersiz değil:** 38 grupta aynı sensör + aynı milisaniye ama değerler farklı | K-12: tekrar anahtarı bu ikili OLAMAZ |
| 5 | Geç olay (>5 s): **178 / 1.171 = %15,20**; en büyük gecikme **119,8 s**; 5–30 s arası hiç yok; 30–60 s: 59, 60–90 s: 47, 90–120 s: 72 | kartla uyumlu (%15, ≤2 dk) → K-13 |
| 6 | **144 mesajda** aynı sensörün `olay_zamani` Kafka sırasında **geri gidiyor** | K-06: Kafka *gönderim* sırasını korur, *olay zamanı* sırasını değil |
| 7 | 1 mesajda `sensor_id` yok, Kafka anahtarı boş metin | kirli kayıt (C'nin Z10'u); A1/A2'de filtre/karantina |
| 8 | 3 bölüm (kit varsayılanı), 200 farklı sensör, dağılım 402/351/418 → en dolu ÷ ortalama **1,071** | K-05/K-06 ön bilgi (1 dk'lık küçük örnek) |
| 9 | Kafka yeni açıldığında üretici ilk saniyede `Coordinator load in progress: retrying` uyarısı verdi, sonra devam etti | README notu / B8 |

**Hoca sorarsa (B1'den):**
- *"Idempotent üretici açıkken neden hâlâ tekrar var?"* → Idempotent üretici yalnızca **ağ/yeniden deneme**
  kaynaklı çift yazmayı önler (aynı üretici oturumu + sıra numarası). Uygulama aynı olayı **iki ayrı `send`** ile
  gönderirse Kafka bunları iki farklı mesaj görür. Kanıt: tekrarlar ardışık ofsette, ayrı mesaj olarak duruyor.
  Bu yüzden tekrar ayıklama **tüketici tarafında** (Spark) yapılmalı.
- *"Tekrarı hangi alanlarla ayıkladınız?"* → Olay kimliği yok; (sensor_id, olay_zamani) 38 grupta çakışıyor →
  tüm alanların birleşimi gerekli (K-12, B5'te karar).
- *"Kafka sırayı garanti ediyor mu?"* → Yalnızca aynı bölüm içinde, **yazılma** sırasını. Olay zamanı sırası değil:
  144 mesajda geri gitti. Olay zamanı sırasını watermark + pencere ile Spark kurar.

---

## B2 ölçümleri — konu tasarımı (24 Kas, kanıt: `kanit/b2/`, `kanit/olcum/B.csv`)

**1) Üretici tepeye çıkabiliyor mu?** `--hiz 4000` → 30 s'de 116.803 olay = **3.893 olay/s** (%97). `--hiz 2000` → 1.946/s.
Tekrar oranı ~%0,2 (Kafka − üretici: 238 / 117.041).

**2) Spark yığın süresi ↔ bölüm sayısı** (`is/olcum/b2_bolum_kapasite.py`; aynı 117.041 mesaj; yığın = 20.000 olay = tepe × 5 s;
iş yükü A1 benzeri: JSON → filtre → watermark 2 dk → 1 dk pencere × sensör; çıkış `noop`; 3 tekrar; ilk yığın hariç)

| Bölüm | Ort. yığın süresi | İşleme hızı | Tepe (4.000/s) payı |
|---|---|---|---|
| 1 | 617 ms | 32.049 olay/s | ~8× fazlası |
| 3 | 507 ms | 39.192 olay/s | ~10× |
| 6 | 516 ms | 38.878 olay/s | ~10× |
| 12 | 508 ms | 39.188 olay/s | ~10× |
En kötü yığın **1.070 ms** (5.000 ms sınırının çok altında). Soğuk başlangıçta ilk yığın 2,8–3,4 s.
**Yorum:** Bu makinede bölüm sayısı darboğaz değil; 3'ten sonra kazanç yok (yığın başına sabit maliyet baskın).
**Sınırlılık:** Tek makine, Spark `local[*]`; çıkış `noop` ve checkpoint yerel → Delta + S3 checkpoint maliyeti B5'te ayrıca ölçülecek.

**3) Anahtar ↔ bölüm dengesi** (en dolu ÷ ortalama; aynı 117.041 mesaj)

| Anahtar | 3 bölüm | 6 bölüm | 12 bölüm |
|---|---|---|---|
| `sensor_id` (200 anahtar) | 1,064 (üreticinin kendi bölümleyicisiyle 1,105) | 1,399 | 1,450 |
| `bolge` (7 anahtar) | **1,700** (17.147 / 33.553 / 66.341) | – | – |
| anahtarsız | **1,007** | – | – |
Not: Aynı anahtar, üretici (Python/librdkafka) ve Spark (Java istemci) ile farklı bölüme düşebiliyor (1,105 ↔ 1,064).
Neden: iki istemcinin varsayılan hash yöntemi farklı — **doğrulandı (4 Ara, `kanit/b8/bolumleyici-dogrulama.txt`):** Python üreticisinin
yazdığı 201 anahtarın 201'i librdkafka'nın `crc32 % 3` formülüyle, yalnız 59'u Java'nın `murmur2 % 3` formülüyle uyuşuyor (3 bölümde rastlantı ≈ 1/3). Pratik sonucu şu: aynı konuya iki farklı
istemci yazarsa anahtar başına sıra garantisi bozulabilir.
Yan bulgu: 53 mesajda `bolge` eksik (%0,045) → C'nin kirli veri sayımına.

**4) acks / idempotent** (`--hiz 100000 --sure 10`, 3 tekrar, kanıt: `kanit/b2/acks-olcum.txt`, `kanit/b2/acks-gunluk/`)

| Ayar | Ort. hız (duvar süresiyle) | Tekrar (Kafka − üretici) |
|---|---|---|
| acks=all + idempotent açık | 48.623 olay/s (2 başarılı tekrar) | ~%0,2 |
| acks=all + idempotent kapalı | 48.272 | ~%0,2 |
| acks=1 | 47.839 | ~%0,2 |
| acks=0 | 48.355 | ~%0,2 |
**Yorum:** Fark %1,6 içinde, yani anlamlı değil. Nedenleri: (1) Kitte tek Kafka düğümü ve replika 1 olduğu için `all` ile `1` aynı işi yapar (beklenecek başka kopya yok).
(2) Darboğaz Python üreticisinin kendisi (olay üretimi, CPU), Kafka'nın onay süresi değil. (3) Ağ hatası olmadığı için yeniden deneme
olmadı → idempotentliğin düzelteceği bir şey yoktu. Tekrarlar (%0,2) idempotent açıkken de var, çünkü uygulama düzeyindeler (B1 bulgu 3).
**Ek bulgu (Z11):** Tepenin ~25 katında (100.000/s) 24 çalıştırmanın 4'ünde üretici `BufferError: Local: Queue full` ile çöktü;
yerel kuyruktaki **100.000 mesaj kayboldu** (ör. v2r3: Kafka'da yalnızca 118.378). Kafka anlık yetişemeyince üreticinin
arabelleği doluyor ve uygulama bunu yakalamıyor → kayıp. acks ayarı bunu önlemez (mesajlar hiç gönderilmemişti).
**Sınırlılık:** Duvar süresi `docker exec` ve Python başlangıcını içeriyor; hız mutlak değil, ayarlar arası karşılaştırma için.

---

## B3 bulguları — "normal dışı" tanımı için veri analizi (24 Kas, toplu 3M olay / 14 gün, kanıt: `kanit/b3/anomali-kesif.txt`)

Betik: `is/olcum/b3_anomali_kesif.py` (DuckDB, tekrarlar ayıklanmış, `sensorler.csv` ile birleştirilmiş). Kısaltma: dss = dirençli
standart sapma = 1,4826 × MAD (medyan mutlak sapma). Uç değerlerden etkilenmez.

| # | Bulgu (ölçülen) | Sonucu |
|---|---|---|
| 1 | **Sıcaklık bölgeye göre çok değişiyor** (ort. Doğu Anadolu 11,0 → Akdeniz 29,45 °C). Bölge içinde sensörler neredeyse aynı (sensör ortalamalarının ss'si ~0,6, sensör içi ss ~3,4) | Taban en az bölge olmalı; sensör ayrımı ek bilgi katmıyor |
| 2 | **Sıcaklıkta günlük döngü var:** bölge içinde saatlik medyan ~8 °C oynuyor; bölge×saat tabanında dss 3,96 → **~1,0** | Taban bölge × saat olursa normal aralık 4 kat daralır |
| 3 | **Nem bölgeye göre değişiyor** (43,5 → 64,9), dağılım dar ve düzgün (ss ~2,5). k=3'te %0,25, k=4'te %0,005, k=5'te **0** | Nemde gerçek sıçrama yok → **3σ ile çıkan nem "anomalileri" sahte alarm** (normal dağılımın kuyruğu) |
| 4 | **Titreşim bölgeden bağımsız** (her yerde ~0,21); gerçek gürültü dss 0,05 ama klasik ss 0,17 (sıçramalar şişiriyor). Sıçramalar dev: medyan **50,8 dss** | Sıçramalar gürültüden çok net ayrılıyor |
| 5 | **Plato testi:** k=4→5→6 artarken oran sabit kalıyorsa yakalanan şey gerçek sıçramadır. Titreşim 0,4017→0,3987→0,3986; sıcaklık (bölge×saat) 0,3999→0,3987→0,3987; sıcaklık (yalnız bölge) 0,373→0,324→0,259 (**plato yok**) | k=5 + bölge×saat tabanı gerçek olayları gürültüden ayırıyor |
| 6 | **Toplam oran, ort ± 3σ:** genel taban %0,399 · bölge %0,675 · sensör %0,672 | Sensör ≈ bölge: korkulan "sensör eşiği T2'yi eşitler" bu veride **gerçekleşmedi**. TX-200 sensör eşiğinde de 1,39 |
| 7 | **Model farkı veride açık:** k=5, bölge×saat → TX-200 sıcaklık %1,12, titreşim %1,13; diğer modeller %0,29–0,30 | A'nın T2'si için güçlü bir sinyal (A kendi sorgusuyla doğrulamalı) |
| 8 | Kirli: 6.050 birebir tekrar; eksik alanlar sensor_id 1.215 · bolge 1.225 · sicaklik 1.184 · nem 1.231 · titresim 1.199; tip/zaman hatası 0 | C'nin Z10 tablosuna |

**Sahte alarm hesabı (hesap, ölçüm değil):** Nemde 3σ kuralı normal verinin ~%0,25'ini işaretliyor. Saniyede 2.000 ölçümde bu ≈ **saniyede
5 sahte alarm** eder. Uyarı sistemi gürültüye boğulur.

---

## B3 bulguları (2) — A1 gecikme deneyi ve sensör oranları (24 Kas, kanıt: `kanit/b3/gecikme.csv`, `kanit/b3/sensor-orani.txt`)

Deney: `is/olcum/b3_gecikme_deneyi.sh` → her çalıştırmada konu sıfırlanır, `is/akis/a1_anomali.py` açılır, iş hazır olunca üretici
`--hiz 2000` (kart ortalaması) ile başlar. Gecikme = yığındaki olayın Kafka'ya girişinden yığının işlenmesinin bitişine kadar geçen süre (en kötü = yığındaki en erken olay).

| Çalıştırma | Yığın | En kötü gecikme: ort / p95 / maks | > 5 s yığın |
|---|---|---|---|
| anlık, trigger 1 s (120 s) | 122 | 1,05 / 1,22 / 1,77 s | 0 |
| anlık, trigger 2 s (120 s) | 62 | 2,07 / 2,21 / 2,43 s | 0 |
| anlık, trigger 5 s (120 s) | 26 | 4,89 / 5,25 / **5,65** s | **18** |
| anlık, trigger 2 s + pencere aynı anda (840 s) | 427 | 2,04 / 2,22 / 2,61 s | 0 |
| 10 dk pencere, append, watermark 2 dk (840 s) | 1 pencere | 128–282 s | – |

- **Formül doğrulandı:** en kötü gecikme ≈ trigger + yığın işleme (~0,5–0,6 s). Trigger 5 s, 5 s sınırını **aşıyor**.
- **Geç ölçüm:** Kafka'ya gelişten itibaren gecikme ~2 s, ama ölçüm anından itibaren **120,9 s**'ye kadar çıkıyor. Ölçüm 2 dk geç geldiği için kaçınılmaz.
- **Pencere (append):** 14 dk'da yalnızca **1** pencere kesinleşti (pencere bitişi + 2 dk watermark beklenir). Teorik en kötü ~12 dk.
- 🔴 **Tasarımı değiştiren bulgu:** Anlık yol saniyede **~12 uyarı** üretiyor (1.435 / 120 s). 10 dk penceresinde **200 sensörün 197'si**
  "eşik aştı" görünüyor. **Tek bir sıçrama, sensörün normal dışı olduğu anlamına gelmiyor.**
- **Sensör oranları (toplu 3M, K-09a kuralı):** 190 sensör **%0,20–0,40**; 10 sensör (hepsi TX-200, sensor-050…059) **%2,0–2,7**;
  aradaki %0,4–2,0 bandı **boş**. Arızalı sensörlerde sıçramalar kümeli: anomaliden sonraki ölçüm %36,2 ihtimalle yine anomali
  (diğerlerinde %0,2–0,5 ≈ taban oranı → bağımsız tekil sıçramalar).
  → "Normal dışı **sensör**" = anomali **oranı** yüksek sensör. Tekil sıçrama = ölçüm hatası (glitch).

---

## B3 bulguları (3) — oran kuralı akışta + arıza atakları (25 Kas, kanıt: `kanit/b3/oran-analiz.txt`, `kanit/b3/ariza-zamani.txt`)

**Akış deneyi (20 dk, `--hiz 2000`, 3 pencere, 600 sensör-pencere):** Sistem gecikmesi medyan **1,1 s**, maks 1,5 s.
Toplu veride arızalı olan 10 sensör akışta **normal** davrandı (%0,15–0,44) → 20 dk içinde arıza yaşanmadı.

| Kural | Yanlış alarm (sensör-pencere) |
|---|---|
| oran > %1 ve ölçüm ≥ N: N=100 / 200 / 300 / 500 / 750 / **1000** | 70 / 33 / 18 / 6 / 3 / **0** |
| oran > %1 ve sıçrama ≥ m: m=3 / 5 / 8 / **10** / 12 | 33 / 12 / 3 / **0** / 0 (569 sağlam sensör-pencere) |
Sağlam bir sensörün oran > %1 iken ulaştığı en büyük sıçrama sayısı **8**.

**Arızanın zaman yapısı (toplu 3M):** Arıza sürekli değil. **Her gün bir kez, 10 sensör aynı anda, ~1–2 saatlik ortak atak**
(ör. 10 Kas 03:00–03:59, 21 Kas 14:00–14:59). Tepe saatte oran **%50,28**. Aynı saatte diğer 15 TX-200 %0,34, diğer modeller %0,29
(etkilenmiyor). Atak dışında bu sensörler de tekil sıçrama düzeyinde.
→ "Arızalı sensör" aslında **"arıza atağı yaşayan sensör"**. A1 kuralı atak başlar başlamaz yakalamalı.

**Çıkarım (hesap, ölçüm değil):** Atakta sensör saniyede ~10 ölçüm (akış hızında) × %50 = saniyede ~5 sıçrama → m=10 eşiği ~2 s'de dolar.
Bunun üstüne ~1,1 s sistem gecikmesi gelir. N=1000 kuralında ise her yeni pencerenin başında 100 s beklenir. **Doğrulama için atak enjeksiyonu gerekli.**
→ Kararlar: K-09c (m = 12), K-09d (enjeksiyon).

---

## B4 bulguları — susan sensör için veri analizi (28 Kas, kanıt: `kanit/b4/`, `kanit/olcum/B.csv`)
- **Toplu veri (14 gün, 2.992.725 ayrı ölçüm, `kanit/b4/toplu-bosluk.txt`):** 200/200 sensör var, hiçbiri geç başlamıyor ya da erken bitmiyor.
  Sensör başına ortalama aralık 80,8 s, **değişim katsayısı 1,02 → gönderim rastgele (Poisson), saat gibi düzenli değil.**
  Uzun boşluklar rastgelelikle birebir açıklanıyor: kendi ortalamasının 5 katı 21.410 (beklenen ~20.160), 10 katı 154 (~136), 20 katı 0 (~0).
  En uzun 21,7 dk. Model/kurulum yılı farkı yok. → **Toplu veride kurgulanmış susma yok** → A'nın T2 "veri kaybı" oranı gürültü tabanı.
- **Akış (`--hiz 2000`, 1.225 s, 2.342.934 mesaj, `kanit/b4/akis-bosluk-b4.txt`):** sensör başına 6,8–10,0 ölçüm/s (medyan 9,8).
  Geç veri %15,00 (kartla aynı), en çok 120,0 s, sensörlere dağınık (%14,0–16,8).
  - **3 gerçek susma**, her biri ~300 s (5 dk), yuvarlak 5 dk sınırında başlıyor: sensor-019 19:25, -114 19:30, -076 19:40 (+ koşu sonunda
    sensor-171 19:45, doğrulanamadı). Olay saatindeki boşluğu geç veri **doldurmuyor** → gerçek susma, ağ gecikmesi değil.
  - **Sağlıklı 197 sensörde en uzun boşluk: olay saatinde 2,04 s, yalnız zamanında gelenlerin varışında 3,05 s.**
  - **Geç veri susmayı gizliyor:** sensör sustuktan sonra eski ölçümleri 96–120 mesaj, **98–118 s** boyunca gelmeye devam ediyor →
    "son mesaj ne zaman GELDİ" kuralı susmayı ~2 dk geç görür; "son mesajın OLAY saati" kuralı hemen görür.
  - **⚠ K-12 için:** (sensor_id, olay_zamani) tekil DEĞİL — üretici paketteki ölçümlere aynı ms'yi basıyor; 300.269 grupta aynı sensörün aynı
    ms'de farklı değerli ölçümleri var. Bu anahtarla tekrar ayıklanırsa gerçek ölçüm silinir. Birebir tekrar içerikle sayıldı: 4.687 (%0,20).
    İlk analizde bu hataya düşüldü, yakalandı ve düzeltildi.
- **Eşik benzetimi (`kanit/b4/esik-benzetim-b4.txt`):** kayıtlı veri 2 s'lik yığınlarla yeniden oynatıldı; şimdi = en yeni olay saati.
  Eşik 2,5 / 3 / 4 s → 3/3 susma, 0 yanlış alarm, gecikme 4,6–4,8 s (aynı; 2 s yığına yuvarlanıyor) · 5 s → 6,6–6,8 · 10 s → 10,6–10,8 ·
  30 s → 30,6–32,6. Duvar saatiyle 2,5 s'de 1 yanlış alarm. İşleme süresi (~1 s) dahil değil.
- **Kit:** Spark konteynerinde pandas yok → durumlu yöntem (applyInPandasWithState) için B4'te geçici kuruldu (pandas 2.1.4, pyarrow 15.0.2).

## Önemli gözlemler (karar değil ama sorulabilir)
- 2026-11-24 · Kit akış iskeleti trigger'ı konsolda 10 s, S3'te 30 s → kartın 5 s uyarısını karşılamaz.
- 2026-11-24 · Kitte tek Kafka düğümü, replika 1 (`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`) → Z0 garanti tablosunda "kopya: 1, üretimde 3" satırı.

## Soru bankası (prova için — her karar eklendikçe büyür)
1. Kafka konunuz kaç bölümlü, neden? → K-05
2. Anahtar neden `sensor_id`; sıralama nerede garanti? → K-06
3. Watermark kaç, kartın hangi sayısından? Kaç olay kaçırdınız? → K-13
4. 5 s uyarıyı 2 dk geç veriyle nasıl bağdaştırdınız? → K-08, K-09
5. Ağ kopan sensör ile susan sensörü nasıl ayırıyorsunuz? → K-10
6. Teslim garantiniz ne, nasıl kanıtladınız? → K-14
7. `acks=all` ne sağlıyor, bedeli ne, neden ölçümde fark çıkmadı? → K-07
8. Kafka çökerse ne oluyor? → B8
9. Idempotent üretici açıkken neden tekrar var? → B1 bulgu 3
10. Tekrarları hangi alanla ayıkladınız; olay kimliği var mı? → B1 bulgu 4, K-12
11. Kafka sıra garantisi olay zamanı sırası mı? → B1 bulgu 6
12. Neden 2 s trigger, kart 5 s diyor? → K-08
13. Tek sıçramaya neden uyarı yok; %1 ve 12 nereden? → K-09b, K-09c
13b. Soru 'son 10 dakika' diyor, neden 1 dk kayan pencere ve 15? → K-09e
14. Arızayı akışta gerçekten yakaladınız mı, nasıl gösterdiniz? → K-09d (enjeksiyon)
15. Raporunuzdaki sayıları ben üretebilir miyim; ekipte sayılar neden tutmuyordu? → K-15
16. Akış çıktısında neden model yok? → K-16
