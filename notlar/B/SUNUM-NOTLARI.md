# Sunum Notları — B (Eren): Akış Hattı · BSM 461 · Grup B231210065 · Şablon IoT

> **Bu dosya ne için?** Sunumda kendi kısmımı kendim anlatacağım. Bu dosya NotebookLM gibi bir araca kaynak olarak
> verilecek; bu yüzden her bölüm tek başına anlaşılır yazıldı. Her konu: **basit anlatım → teknik ayrıntı →
> sayı/kanıt → hocanın sorabileceği sorular ve cevapları.** Sayılar yalnızca ölçtüklerimizdir (kaynak: `kanit/olcum/B.csv`).
> Karar gerekçelerinin tam hâli: `B-karar-defteri.md`.

**Sunumdaki yerim:** 3,5–5. dakika → akış tarafının en önemli kararı (watermark), ölçümüyle.
5–7. dakika → canlı gösterim: akış hattı veri işliyor (aksarsa ekran kaydı). Son 2 dakikadaki sorular: her karar sorulabilir.

---

## 0. Projenin bizim parçası tek cümlede

Sensörlerden saniyede 2.000 ölçüm geliyor. Biz bu ölçümleri Kafka'da sıraya koyuyor, Spark ile canlı işliyor ve
iki soruya **5 saniye içinde** cevap üretiyoruz: *Hangi sensör normal dışına çıktı?* ve *Hangi sensör sustu?*

```
üretici.py ──▶ Kafka (konu: sensorler) ──▶ Spark akış işi ──▶ Delta tablo (S3) ──▶ C'nin panosu / Mongo
sahte sensör   "defter": mesajları        her birkaç sn'de     akis_iot_a1
ölçümü üretir  numaralı sırayla tutar      okur, hesaplar        akis_iot_a2
```

## 1. Senaryo kartı ve ana çelişki (sunumun kalbi)

| Hız | Tepe | Uyarı süresi | Geç veri | Kayıp sınırı |
|---|---|---|---|---|
| 2.000 ölçüm/s | ×2 = 4.000/s | **5 s** | olayların **%15**'i **2 dk**'ya kadar geç | sayılmayan olay **≤ %0,1** |

**Basit anlatım:** Az olay kaçırmak için geç gelenleri 2 dakika beklemem gerekiyor. Ama uyarıyı 5 saniyede vermem
gerekiyor. İkisi aynı anda olamaz. Hangisinden nasıl ödün verdiğimizi **deneyle** gösteriyoruz.
**Çözümün özeti:** [B3/B6'da doldurulacak]

## 2. Temel kavramlar (kendi cümlelerimle)

- **Kafka bir defterdir, kuyruk değil.** Her mesaj sıra numarasıyla (**offset**) yazılır. Okunan mesaj silinmez,
  defterde kalır. Her okuyucu kendi **ayracını** tutar.
- **Konu (topic):** Defterin adı. Bizimki `sensorler`.
- **Bölüm (partition):** Defter, paralel okunabilsin diye birkaç ciltten oluşur. **Sıra yalnızca aynı cilt içinde korunur.**
- **Anahtar (key):** Mesajın hangi cilde yazılacağını belirler. Anahtarımız `sensor_id` → aynı sensör hep aynı ciltte.
- **Geç veri:** Ölçüm 10:00'da alındı ama 10:02'de geldi. Olay zamanı ile geliş zamanı farklı.
- **Watermark:** Spark'a "en fazla şu kadar geç gelen veriyi bekle, daha geç geleni at" demek.
  Uzun watermark → az kayıp ama geç sonuç. Kısa watermark → hızlı sonuç ama daha çok kayıp.
  (Bizde — update kipinde — uzun watermark sonucu geciktirmiyor, belleği büyütüyor; bkz. §8.)
- **Checkpoint:** Spark'ın "nerede kaldım" defteri. İş çökerse oradan devam eder.
- **Delta:** S3'teki tablo biçimi. Yazma ya tamamen olur ya hiç olmaz (yarım tablo kalmaz).

## 3. Veriyi tanıdık (B1) — ne bulduk?

**Basit anlatım:** Üreticiyi 1 dakika çalıştırıp Kafka'ya düşen 1.171 mesajın hepsini bir betikle saydık.
Desenleri kodu okuyarak değil, **veriyi sayarak** bulduk.

| Bulgu | Sayı (ölçülen) | Neden önemli |
|---|---|---|
| Mesaj alanları | `olay_zamani, sensor_id, bolge, sicaklik, nem, titresim` · **olay kimliği yok** | Tekrarı ayıklamak zorlaşıyor |
| Geç olay | **%15,2** (178/1.171), en geç **119,8 s** | Kartla uyumlu; watermark'ı bu belirler |
| Tekrar | Üretici 1.168 dedi, Kafka'da 1.171 → **3 birebir kopya** | Sayımı şişirir; Spark'ta ayıklanmalı |
| Aynı sensör + aynı milisaniye, farklı değer | **38 grup** | "sensör + zaman" ile ayıklarsam gerçek veriyi silerim |
| Kafka sırasında olay zamanı geri giden | **144 mesaj** | Kafka yazılma sırasını korur, olay zamanı sırasını değil |
| `sensor_id` eksik | **1 mesaj** | Kirli kayıt, filtrelenmeli |

**Soru-cevap:**
- *S: Idempotent üretici açıkken neden hâlâ tekrar var?* → C: Idempotent ayar yalnızca **ağ hatasında yeniden
  denemenin** çift yazmasını önler. Burada uygulama aynı olayı iki ayrı kez gönderiyor; Kafka bunları iki farklı mesaj görür.
  Kanıt: kopyalar aynı bölümde, ardışık iki ayrı offset'te duruyor. Bu yüzden ayıklamayı Spark tarafında yapıyoruz.
- *S: Kafka sırayı garanti ediyor mu?* → C: Yalnızca aynı bölüm içinde ve yalnızca **yazılma** sırasını.
  Olay zamanı sırasını değil; 144 mesajda geri gittiğini ölçtük. Olay zamanı düzenini Spark'ta watermark ile kuruyoruz.

## 4. Karar: Spark Kafka'yı nereden okumaya başlar? → `earliest` (K-04)

**Basit anlatım:** Spark işi ilk açıldığında defterin başından mı okusun, yoksa yalnızca yeni mesajları mı? Ben
**baştan (earliest)** seçtim, çünkü deneylerde hiçbir olay kaçmasın istedim.

**Örnekle:** Üreticiyi 10:00:00'da başlattım, Spark işi ancak 10:00:25'te açılabildi. `latest` seçseydim ilk 25 saniyenin
olaylarını hiç görmeyecektim ve deneyde bunları yanlışlıkla "watermark kaybı" sanacaktım. `earliest` ile hepsini okuyorum.
Bedeli: defterde eski deneylerden kalan mesaj varsa onları da okur. Bu yüzden her deneyden önce konuyu ve checkpoint'i temizliyorum.

**Gerçek sistemde ideal olan:** İlk kurulumda `latest`, çünkü geçmiş 7 günün olayları için uyarı yağdırmak anlamsız.
Sonraki her başlatmada iş **checkpoint**'ten devam eder. Asıl güvence bu ayar değil, checkpoint'tir.

**Soru-cevap:**
- *S: İş yeniden başlarsa nereden devam eder?* → C: Checkpoint'teki offset'ten. Checkpoint varken bu ayar hiç kullanılmaz.
- *S: Checkpoint silinirse?* → C: `latest` ile aradaki veri sessizce atlanır (kayıp). `earliest` ile eski veri yeniden işlenir (çift sayım).
- *S: `latest` geç gelen olayı kaçırır mı?* → C: Hayır. `latest` deftere *yazılma* sırasıyla ilgili, olay zamanıyla değil.

## 5. Konu tasarımı (B2) — bölüm sayısı, anahtar, acks

**Benzetme (postane):** Sensörler mektup gönderiyor. Kafka postane; mektupları **kutulara** atıyor. **Bölüm = kutu.**
Spark'ın okuyucuları memurlar; bir kutuya aynı anda bir memur bakabilir. **Anahtar = "mektup hangi kutuya?" kuralı.**

### 5.1 Kaç bölüm? → 3 (K-05)
**Kendi cümlem:** "Ölçümde 1, 3, 6 ve 12 bölümün hepsi tepe yükü 5 saniyenin çok altında işledi; 3 bölüm en dengeli dağılımı verdi
ve gelecekte üç makineye bölmeye izin veriyor."

**Nasıl ölçtüm:** Tepe yük 4.000 olay/s, uyarı 5 s → her 5 saniyede 20.000 olay gelir. Aynı 117.041 olayı 1, 3, 6 ve 12 bölümlü
konulara koydum. Spark'ın 20.000'lik her yığını kaç ms'de işlediğini 3'er kez ölçtüm.

| Bölüm | 20.000 olayı işleme süresi | Saniyede | Tepenin kaç katı |
|---|---|---|---|
| 1 | 617 ms | 32.049 | ~8 |
| 3 | 507 ms | 39.192 | ~10 |
| 6 | 516 ms | 38.878 | ~10 |
| 12 | 508 ms | 39.188 | ~10 |

**Ne çıktı:** Hız her seçenekte yetiyor; 3'ten sonra artmıyor. O yüzden karar hızla değil, **dengeyle** ve **büyüme payıyla** verildi.
Bölüm sayısı sonradan azaltılamıyor.

**Soru-cevap:**
- *S: Yük 10 katına çıkarsa?* → C: Bu makinede ölçülen sınır ~39.000/s, yani tepenin ~10 katı. Ötesi için bölüm artırılır ve
  okuma birden çok makineye yayılır. Bölüm artırımı sensörlerin hangi bölüme gittiğini değiştirdiği için planlı yapılır.
- *S: Bölüm sayısını azaltabilir misiniz?* → C: Hayır, Kafka izin vermez; yeni konu açıp taşımak gerekir.
- *S: Replika neden 1?* → C: Kitte tek Kafka sunucusu var. Gerçek sistemde 3 kopya ve "en az 2 kopya yazmadan onay verme" (`min.insync.replicas=2`).
- *S: Bu ölçümün sınırı ne?* → C: Tek bilgisayar, sonuç hiçbir yere yazılmadı. S3'e Delta yazma maliyetini B5'te ayrıca ölçtüm. [B5 sonucu eklenecek]

### 5.2 Anahtar? → `sensor_id` (K-06)
**Kendi cümlem:** "Aynı sensörün ölçümleri aynı bölümde geliş sırasıyla kalsın diye sensor_id seçtim; 3 bölümde dağılım dengeli (1,06),
bölge anahtarı ise bir bölümü 4 kat doldurdu."

| Anahtar | En dolu bölüm ÷ ortalama (3 bölüm) | Yorum |
|---|---|---|
| `sensor_id` (200 sensör) | 1,06 | dengeli + sensör başına sıra |
| `bolge` (7 bölge) | 1,70 | bir bölüm diğerinin ~4 katı → sıcak bölüm |
| anahtarsız | 1,01 | en dengeli ama sensörün mesajları dağılır, sıra yok |
Ayrıca `sensor_id` ile 6 bölümde 1,40, 12 bölümde 1,45 → 200 anahtar az; bölüm çoğaldıkça denge bozuluyor (5.1'in de gerekçesi).

**Sıra neden önemli (örnek):** sensor-012 önce "95 °C" (alarm), sonra "20 °C" (düzeldi) gönderdi. Aynı bölümde sırayla dururlar,
okuyan doğru anlar. Farklı bölümlerde "20" önce okunabilir ve "alarm sürüyor" diye yanlış sonuç çıkar.

**Soru-cevap:**
- *S: Sıra nerede garanti?* → C: Yalnızca aynı bölüm içinde ve yazılma sırası olarak. Konunun tamamında garanti yok.
- *S: Spark sorgunuz bu sıraya mı güveniyor?* → C: Hayır. Spark sensöre göre gruplarken veriyi yeniden dağıtıyor ve ölçüm saatine
  (olay zamanı) göre çalışıyor. Bu yüzden iki sorumuzun sonucu anahtardan etkilenmiyor. Anahtarın getirisi Kafka'yı doğrudan okuyan
  başka programlar ve tekrar kopyalarının aynı bölüme düşmesi.
- *S: Tek bir sensör çok yoğun gönderirse?* → C: O bölüm ısınır. Çözümü anahtara rastgele bir ek koymak (tuzlama); bedeli o sensörün sırasının kaybı.

### 5.3 Üretici onayı: acks=all + idempotent (K-07)
**Benzetme:** Gerçek Kafka'da aynı mektubun kopyasını tutan birkaç şube var. `acks` = "mektubu bıraktıktan sonra ne zaman 'tamam' diyeyim?"
- `acks=0`: kapıya atıp gidiyorum, makbuz yok → kaybolsa haberim olmaz.
- `acks=1`: ana şube makbuz veriyor, kopyalar henüz yok → ana şube o an yanarsa mektup gider.
- `acks=all`: makbuzu ancak bütün şubeler kopyayı alınca veriyorlar → en güvenli, biraz bekletir.
- **Idempotent:** Makbuz yolda kaybolup mektubu tekrar atarsam postane sıra numarasından aynı mektup olduğunu anlar, ikincisini almaz.

**Gerekçe:** "Kartımızda kayıp sınırı %0,1; gerçek sistemde bir Kafka sunucusu çökerse yalnızca bütün kopyaları yazılmış mesajı onaylatmak
kaybı önler. Kitte tek sunucu olduğu için bu güvencenin bedeli ölçülemedi: dört ayar arasında fark %1,6'nın altında kaldı."

| Ayar | Saniyede gönderilen (3 tekrar) | Çift mesaj |
|---|---|---|
| all + idempotent | 48.623 | %0,2 |
| all, idempotent kapalı | 48.272 | %0,2 |
| 1 | 47.839 | %0,2 |
| 0 | 48.355 | %0,2 |

**Neden fark yok:** (1) Kitte tek şube (tek Kafka sunucusu) → "hepsini bekle" = "ana şubeyi bekle". (2) Yavaş olan mektubu yazan
(Python üreticisi), postane değil. (3) Ağ sorunu olmadı → tekrar gönderim yok → idempotentin düzelteceği bir şey yok.

**Beklenmedik bulgu (kırılma):** Tepenin ~25 katında (100.000/s) 24 çalıştırmanın 4'ünde üretici `Queue full` ile çöktü ve elindeki
100.000 mesaj kayboldu. Postane bir an yavaşladı, çanta taştı. Bu kaybı acks önleyemez, çünkü mesajlar postaneye hiç ulaşmamıştı.

**Soru-cevap:**
- *S: Ölçümde fark yoksa faydasını nereden biliyorsun?* → C: Kırılma deneyinde Kafka'yı yazma sırasında durdurup acks=0 ile acks=all'da
  kaybı saydım. [B8 sonucu eklenecek]
- *S: acks=all kaybı tamamen önler mi?* → C: Hayır. Henüz gönderilmemiş, üreticinin kuyruğunda bekleyen mesajları korumaz (Queue full bulgusu).
- *S: Bedeli ne?* → C: Gerçek sistemde her mesajda en yavaş kopyayı beklemek, yani gecikme. Bir kopya düşerse yazma reddedilir:
  kullanılabilirlik yerine tutarlılığı seçmiş oluyoruz.

## 6. A1 — normal dışı sensör (B3)

### 6.1 "Normal dışı" ne demek? (K-09a, A ile ortak)
**Kural:** Bir ölçüm, kendi bölgesinin **o saatteki** ortanca (medyan) değerinden, normal oynama payının **5 katından** fazla saparsa anomalidir.
Eşikler 3 milyonluk geçmiş veriden bir kez hesaplandı (7 bölge × 24 saat × 3 ölçü). Akış ve toplu taraf aynı tabloyu kullanıyor.

**Kendi cümlem:** "Normal değer bölgeye ve günün saatine göre değişiyor; bu tabanla 5 katlık eşikte alarm oranı k arttıkça sabit kaldı (%0,40),
yani yalnızca gerçek sıçramaları yakalıyor. 3σ kuralı ise nemde hiç sıçrama yokken saniyede yaklaşık 5 sahte alarm üretiyordu."

**Neden bölge ve saat?** Doğu Anadolu'nun ortalaması 11 °C, Akdeniz'inki 29 °C. Bölge içinde gece-gündüz farkı ~8 °C. Saat de hesaba
katılınca normal oynama payı ±4 °C'den ±1 °C'ye iniyor, yani eşik 4 kat daha keskinleşiyor.

**Plato testi (en güçlü kanıtım):** Alarmın hassasiyetini azaltıyorum (k=4→5→6). Alarm sayısı düşmeye devam ediyorsa yakaladığım şey gürültü,
sabit kalıyorsa gerçek olay. Gerçek bir yangın, alarm az hassas olsa da alarmı çaldırır.

| | k=4 | k=5 | k=6 |
|---|---|---|---|
| Titreşim | %0,402 | %0,399 | %0,399 → sabit, gerçek |
| Sıcaklık (bölge + saat) | %0,400 | %0,399 | %0,399 → sabit, gerçek |
| Sıcaklık (yalnız bölge) | %0,373 | %0,324 | %0,259 → düşüyor, günlük döngü karışıyor |
| Nem | %0,005 | 0 | 0 → gerçek sıçrama yok |

**Neden 3σ değil?** Normal dağılımda değerlerin ~%0,27'si zaten 3σ dışındadır. Nemde tam bu oranı buldum (%0,25), yani bunlar sahte alarm.
Saniyede 2.000 ölçümde bu, saniyede ~5 sahte alarm eder (hesap). Her tostta çalan yangın alarmını kimse ciddiye almaz.

**Neden ortalama değil medyan?** Dev sıçramalar ortalamayı ve oynama payını şişiriyor. Titreşimde ortalamayla hesaplanan oynama 0,17,
gerçek oynama 0,05. Sıçramalar gerçek oynamanın ortalama 50 katı.

**Yan bulgu (A'nın T2'si için):** TX-200 modeli diğer modellerden ~4 kat fazla anomali üretiyor (%1,12'ye karşı %0,30).

**Soru-cevap:**
- *S: Bu kural neyi kaçırır?* → C: 5 kattan küçük ama sürekli kayan (drift eden) bir sensörü. Bu bir sıçrama değil eğilimdir ve ayrı bir yöntem ister.
- *S: Sensör başına eşik neden değil?* → C: Ölçtüm: aynı bölgedeki sensörler neredeyse aynı davranıyor; sensör ve bölge tabanı aynı oranı verdi
  (%0,672 ↔ %0,675). Bölge daha basit (504 satıra karşı 600) ve açıklaması kolay.
- *S: Akıştaki anomaliyle toplu tablodaki aynı mı?* → C: Evet, ikisi aynı eşik tablosunu okuyor.

### 6.2 Spark kaç saniyede bir bakar? → 2 saniye (K-08)
**Kavram:** Spark akışı tek tek değil, küçük paketler (mikro-yığın) hâlinde işler. "Trigger" paketlerin kaç saniyede bir alınacağıdır.
Benzetme: Postacı kutuyu her 2 saniyede bir boşaltıyor. Bir mektup en kötü ihtimalle 2 saniye kutuda bekler, üstüne ayıklama süresi eklenir.

**Ölçtüğüm:** En kötü uyarı gecikmesi: trigger 1 s → 1,77 s · **2 s → 2,43 s** · 5 s → 5,65 s (yığınların çoğu 5 s'yi aştı).

**Kendi cümlem:** "Ölçümde en kötü uyarı gecikmesi trigger 2 sn'de 2,4 sn, 5 sn'de 5,65 sn çıktı; 5 sn trigger kartın sınırını yığınların
çoğunda aşıyor. 1 sn daha hızlı ama iki kat fazla küçük dosya üretiyor; 2 sn sınırın yarısında kalarak ikisini dengeliyor."

**Soru-cevap:**
- *S: Kart 5 s diyor, neden 5 değil?* → C: Gecikme = bekleme + işleme. 5 s bekleyip üstüne yarım saniye işlersem sınırı aşarım; ölçtüm, aştı.
- *S: Bedeli?* → C: Her 2 saniyede bir yazma = çok sayıda küçük dosya. Delta'nın sıkıştırma (OPTIMIZE) özelliğiyle çözülür, B5'te ölçeceğim.

### 6.3 "Normal dışı sensör" = tek sıçrama değil, sıçrama ORANI (K-09b)
**Sorun:** Her sıçramaya uyarı verince saniyede ~12 uyarı çıktı; 200 sensörün 197'si "arızalı" göründü.
**Bulgu:** Veride her sensör ara sıra tek bir saçma değer üretiyor (%0,2–0,4). Bu ölçüm hatası. Gerçekten arızalı 10 sensör (hepsi TX-200)
ise %2,0–2,7 oranında ve art arda sıçrıyor. Arada boşluk var: %0,4 ile %2,0 arasında hiç sensör yok.
Benzetme: Hastane monitörü kablo oynadığında bir kez öter; hemşire tek ötüşe koşmaz, ötüşler sıklaşınca koşar.

**Kural:** Sensör, 10 dakikalık pencerede sıçrama oranı **%1'i** geçerse normal dışıdır. %1 iki grubun tam arasında.
Pencerenin bitmesini beklemiyorum; satır her 2 saniyede güncelleniyor (update kipi), eşik geçildiği anda uyarı çıkıyor.

**Kendi cümlem:** "Veride her sensör ara sıra tekil sıçrama yapıyor (%0,2–0,4), oysa arızalı 10 sensör %2,0–2,7 oranında ve kümeli sıçrıyor.
Bu yüzden 'normal dışı sensör'ü tek bir ölçümle değil, 10 dakikalık penceredeki sıçrama oranıyla (%1 eşiği) tanımladım ve satırı her
2 saniyede güncelleyerek 5 saniye sınırını koruyorum."

- *S: Pencere 10 dk, 5 s'yi nasıl tutuyorsun?* → C: Hız ve kesinlik iki ayrı an. Uyarı eşik geçildiği yığında (~2 s) çıkıyor; kesin sayı pencere
  kapanıp geç veri süresi (watermark) geçince oluşuyor.

### 6.4 "En az 12 sıçrama" şartı (K-09c)
**Sorun:** Pencere yeni başladığında 50 ölçümde 1 sıçrama bile %2 eder → sağlam sensöre yanlış alarm.
**İki çare denedim (20 dk akış, 600 sensör-pencere):**
- "En az 1000 ölçüm olsun": yanlış alarm 0, ama her pencere başında 100 saniye kör.
- "En az m sıçrama olsun": sağlam sensörler tesadüfen en fazla **8** sıçramaya ulaştı; m=10'da yanlış alarm 0. Pay bırakıp **12** seçtim.

**Kendi cümlem:** "Sağlam sensörler 20 dakikalık akışta tesadüfen en fazla 8 sıçramaya ulaştı; 12 eşiği 600 sensör-pencerede sıfır yanlış
alarm verirken, yarı yarıya sıçrayan bir arıza atağını birkaç saniyede yakalaması bekleniyor. Ölçüm sayısına dayalı eşik ise her pencere
başında 100 saniye kör kalıyordu." [tespit süresi enjeksiyon deneyinden sonra eklenecek]

- *S: Zayıf noktası?* → C: Atak pencerenin sonlarına doğru başlarsa, pencerede biriken normal ölçümler oranı aşağı çeker ve %1'i geçmek
  birkaç saniye uzar (hesapla en kötü ~8 s). Bunu enjeksiyon deneyinde ölçüyorum. [sonuç eklenecek]

### 6.5 Arızayı akışta nasıl gösterdim? → arıza enjeksiyonu (K-09d)
**Bulgu:** Geçmiş veride arıza sürekli değil: **günde bir kez, 10 sensör aynı anda, 1–2 saatlik atak**; atak sırasında ölçümlerin yarısı sıçrama.
20 dakikalık akış deneyime bu atak denk gelmedi.
**Çözüm:** Normal akış sürerken bu 10 sensör için, geçmiş veride ölçtüğüm atak davranışını (oran %50, gerçek sapma büyüklükleri) Kafka'ya
basıyorum ve uyarının kaç saniyede çıktığını ölçüyorum. Benzetme: Yangın tatbikatı. Gerçek yangını beklemiyorsun; duman makinesiyle
dedektörün kaç saniyede öttüğünü ölçüyorsun.

**Kendi cümlem:** "Arıza atakları günde bir kez rastgele bir saatte geldiği için akışta beklemek pratik değil; toplu veride ölçtüğüm atak
davranışını (oran %50, gerçek sapma büyüklükleri) akışa enjekte ederek tespit süresini doğrudan ölçtüm."

**Nasıl ayarladım (28 Kas, deney `enj1`):**
- Atağın şekli toplu veriden: atak saatinde ölçümlerin medyan %50,5'i sıçrama; sıçramalarda sıcaklık medyan +27,2 °C, titreşim +2,57.
  Bu 3.102 gerçek sapma satırından rastgele seçip o anki bölge×saat medyanına ekliyorum (`kanit/b3/atak-ozet.txt`).
- Hız: normal üretici sensör başına ~9,6 ölçüm/s (ölçtüm) → atakta sensör başına 10 sıçrama/s ekliyorum → ölçümlerin ~yarısı sıçrama.
  Kafka'dan geri okuyup kontrol ettim: atak sırasında pay **%51,5–53,9** (hedef %50,5; toplu veride sensörlerin yarısı %45–55 arası).
- Zamanlama: 4 atak, her biri 30 s, ayrı pencerelerde; pencerenin 5. / 300. / 570. / 595. saniyesinde başlıyor.
  Neden? Kova benzetmesi: oran "kovadaki suya damlatılan mürekkep". Kova boşken (pencere başı) birkaç damla rengi değiştirir;
  doluyken (pencere sonu) çok damla gerekir → tespit pencere sonunda yavaşlar mı, onu ölçmek istedim.

**Ölçülen (canlı, 40 tespit = 4 atak × 10 sensör):**
| Atak pencerenin neresinde | Yakalanan | Tespit süresi (medyan / en çok) | 5 s içinde |
|---|---|---|---|
| Başı (5. s) | 10/10 | 2,76 / 2,76 s | 10/10 |
| Ortası (300. s) | 10/10 | 4,44 / 4,44 s | 10/10 |
| Sonu (570. s) | 10/10 | 4,45 / **6,34 s** | 7/10 |
| Sınır (595. s) | 10/10 | 5,36 / **5,36 s** | 0/10 |
| **Toplam** | **40/40** | **4,44 / 6,34 s** | **27/40** |

- **Arıza her seferinde yakalandı**, ama pencere sonunda 5 s sınırı aşıldı → tahmin ettiğim "oran seyrelmesi" gerçek.
- Süreler 2,4 / 4,4 / 6,3 s'de kümeleniyor: Spark 2 s'de bir bakıyor (K-08); uyarı ya 1., ya 2., ya 3. yığında çıkıyor.
- **1 yanlış alarm:** sağlam sensor-129, pencerenin ilk ~90 saniyesinde tesadüfen 12 sıçrama yaptı → 12/966 = %1,24 → alarm.
  Pencerenin tamamında oranı yalnız %0,45. Yani pencere BAŞINDA payda küçük olduğu için oran oynak → yanlış alarm.
  Aynı kusurun iki yüzü: pencere sonunda yavaş, pencere başında oynak. → **K-09e** (bkz. 6.6).

- *S: Veriyi uydurmuş olmuyor musun?* → C: Atağın oranı ve büyüklüğü gerçek veriden ölçüldü; yalnızca ne zaman başlayacağını ben seçtim.
  Raporda da "enjeksiyon" diye açıkça yazıyorum. Aynı aracı canlı gösterimde kullanacağım.
- *S: Yanlış alarmı nasıl açıklıyorsun?* → Sensörün o 10 dakikadaki mesajlarını Kafka'dan geri okudum: 26 gerçek sıçrama, 12'si ilk
  90 saniyede kümelenmiş. Kural pencere başında oynak olduğu için alarm verdi; bu bulgu kuralı değiştirmemize yol açtı (K-09e).

### 6.6 Kuralı neden değiştirdim? → 10 dk sabit pencere yerine 1 dk kayan pencere (K-09e)
**Basit anlatım:** "Son 10 dakikanın oranı" yerine "son 1 dakikada kaç sıçrama" sayıyorum, ve bu 1 dakikayı 10 saniyede bir kaydırıyorum.
Kova hep aynı büyüklükte (1 dk ≈ 600 ölçüm) → ne başta oynak ne sonda yavaş.

**Nasıl karşılaştırdım (çevrimdışı tekrar oynatma):** Deneyin 5,7 milyon mesajı Kafka'da duruyordu. Aynı mesajları aynı sırayla 5 farklı kurala
verdim; her kural birebir aynı veride yarıştı. Doğrulama: mevcut kural (R0) çevrimdışında da tam olarak aynı tek yanlış alarmı (sensor-129)
verdi → yöntem güvenilir. Canlı süre ≈ çevrimdışı süre + ~2 s (Spark'ın 2 s'lik yığını; R0'da ikisini karşılaştırarak ölçtüm).

**Çevrimdışı sonuç (aynı veri, 7 kural):**
| Kural | En uzun tespit (canlı tahmini) | Yanlış alarm |
|---|---|---|
| 10 dk sabit, ≥12 (eski) | 6,34 s (ölçüldü) | 1 |
| 2 dk sabit, ≥12 | ~3,4 s | 2 |
| 10 dk kayan (1 dk adım), ≥12 | ~3,4 s | 4 |
| 1 dk kayan (10 s adım), ≥12 | ~3,4 s | 0 |
| **1 dk kayan (10 s adım), ≥15 — SEÇİLEN** | ~3,7 s | 0 |
| 1 dk kayan (10 s adım), ≥20 | ~4,2 s | 0 |

**Neden 15:** Sağlam 190 sensörün herhangi bir dakikadaki en çok sıçraması **10** (çoğu 5–7). Atakta dakikada ~600. 12 sağlamın yalnız 2
üstünde; 15 → 5 üstünde ve sadece 0,3 s yavaş.

**Canlıda doğruladım (`enj2`, aynı 4 konum × 10 sensör):** 40/40 yakalandı · en uzun **3,67 s** (tahmin ~3,7 s) · medyan 2,81 s ·
**40/40 5 s içinde · 0 yanlış alarm.** Eski kuralla pencere sonunda 6,34 s idi → şimdi 2,56 s. Konum artık süreyi belirlemiyor.

**Yolda bulduğum hata:** Üst üste binen 6 kayan pencere aynı anda eşiği geçince aynı sensör için 6 uyarı basılıyordu. Düzelttim: 10 dk'lık
rapor penceresinde sensör başına tek uyarı. (Tespit süresi etkilenmedi.)

**Kendi cümlem:** "10 dakikalık sabit pencerede oranın paydası sürekli büyüdüğü için pencere sonunda geç, başında oynak kalıyordu. 1 dakikalık
kayan pencereye geçtim ve eşiği sağlam sensörlerin ölçülen en yüksek değerinin 5 üstüne koydum: 40 atağın 40'ı en çok 3,7 saniyede,
yanlış alarmsız yakalandı."

- *S: Soru "son 10 dakika" diyor?* → Tespit 1 dakikalık kayan sayımla; rapor tablosu yine 10 dakikalık pencere başına bir satır (B5).
- *S: Bedeli?* → Her ölçüm 6 pencereye girer, durum 6 kat; ama yalnız sayaç tutuluyor (200 sensör × ~18 pencere), küçük.

## 7. A2 — susan sensör (B4)

### 7.1 Soru neden zor? "Gelmeyen" veriyi aramak
**Basit anlatım:** A1'de gelen ölçüme bakıyorduk. A2'de **gelmeyen** ölçümü arıyoruz. 200 kişilik sınıfta yoklama gibi: devamsızı bulmak için
gelenlere bakmak yetmez, **listeyle** karşılaştırmak gerekir. Zorluk: geç kalan (ağ gecikmesi) ile hiç gelmeyeni (susma) ayırmak.

### 7.2 Veriden ne öğrendik? (ölçtük, üreticinin koduna bakmadık)
- **Toplu veride (14 gün) susma yok.** Sensörler rastgele aralıkla gönderiyor (yağmur damlası gibi, saat gibi değil: değişim katsayısı 1,02).
  Uzun boşluklar rastgelelikten beklenen sayıyla birebir tutuyor (10 kat boşluk: beklenen ~136, ölçülen 154). → A'nın T2 "veri kaybı" bir gürültü tabanı.
- **Akışta gerçek susma var:** 50 dakikada 10 susma; neredeyse hepsi **tam 5 dakika** ve **5 dakikalık saat sınırında** başlıyor (20:15, 20:20 …).
- **Sağlıklı sensör en fazla ~2,1 s sessiz kalıyor** (saniyede ~10 ölçüm). Susma ise 300 s. Arada büyük boşluk var → ayırmak kolay.
- **Geç veri susmayı gizliyor (en önemli bulgu):** sensör sustuktan sonra eski ölçümleri **~2 dakika** boyunca damla damla gelmeye devam ediyor.
  Benzetme: arkadaşın yazmayı bırakmış, ama eski mesajları ağdan 2 dk boyunca düşüyor. "Son mesaj ne zaman **geldi**?" dersen hâlâ yazıyor sanırsın;
  "son mesajın **içindeki saat** kaç?" dersen sustuğunu hemen görürsün. → **Son görülme = olay saati (`olay_zamani`).**

### 7.3 Kural (K-10)
`susuyor = şimdi − sensörün son olay saati > 3 s` (B4'te 4 s idi; 2 Ara'da K-10b ile 3 s, bkz. §7.6)
- **Şimdi = bütün sensörlerdeki en yeni olay saati** (duvar saati değil). Kafka ya da üretici takılırsa "şimdi" de durur → 200 sensör birden
  "sustu" diye yanlış alarm çıkmaz. Yani **boru hattı arızasını sensör arızasından ayırıyor.**
- **Eşik (B4'te 4 s, şimdi 3 s):** B4'te "2,5 / 3 / 4 s aynı gecikmeyi veriyor, 4 s bedava" demiştim. Bu, benzetimin hep aynı başlangıç
  anını kullanmasından doğan **yapay** bir sonuçtu; düzeltip 3 s'ye indirdim (§7.6).

### 7.4 İki yöntemi yarıştırdım (aynı Spark işi, aynı 30 dk canlı veri)
| | **Tablo + yoklama listesi (seçilen)** | Spark'ın durumlu zaman aşımı |
|---|---|---|
| Yakalanan susma | **7/7** | 5/7 |
| Yanlış alarm | 0 | 0 |
| Susmadan alarma | **4,6–5,1 s** (medyan 5,0) | 7,3–8,2 s |
| Kaçırdığı | — | hiç veri göndermeyen sensör, koşu başında zaten susan sensör |

- **Neden durumlu yöntem geç?** Spark zaman aşımını bir sonraki yığında işliyor → her susmada +1 tur (~3 s).
- **Neden iki susmayı kaçırdı?** Spark yalnız **sesini duyduğu** sensör için hafıza açıyor. Hiç ses vermeyeni asla fark etmiyor. Listeyle yoklama yapan ise görüyor.
- **Pencerede sayım** (dakikada 0 ölçüm = sustu) hiç olmadı: Spark gelmeyen sensör için "0" satırı üretmez; ayrıca watermark yüzünden ≥2 dk gecikir.

**Kendi cümlem:** "Susan sensörü, son ölçümünün olay saatini bütün sensörlerin en yeni olay saatiyle karşılaştırarak buluyorum. İki yöntemi
aynı canlı veride yarıştırdım: listeyle yoklama yapan yöntem yedi susmanın yedisini en çok 5,1 saniyede, yanlış alarmsız yakaladı; Spark'ın durumlu
zaman aşımı üç saniye geç kaldı ve hiç veri göndermeyen sensörü göremedi."

### 7.5 Soru-cevap
- *S: 5 s sınırını tutturuyor musunuz?* → **Evet (2 Ara, K-10b):** koşu ortasındaki susmalar **4,2–4,4 s**'de, yanlış alarmsız yakalanıyor.
  Önceki ayarda (eşik 4 s, yığın 2 s) 10 susmada 4,5–6,3 s idi; tavan ~7 s'ydi. Nasıl düzelttiğim §7.6'da.
- *S: Ağ kopması ile susmayı nasıl ayırıyorsunuz?* → Susmada olay saatindeki boşluk sonradan hiç dolmadı (7/7). Ağ kopmasında geç veri gelince
  boşluk dolar ve alarm "döndü" satırıyla kapanır. Bunu Kafka'yı durdurarak sınayacağım (B8).
- *S: İş yeniden başlarsa son görülme tablosu ne olur?* → Şu an sürücü belleğinde; B5'te Delta'ya yazılıp başlangıçta geri okunacak, B7'de sınanacak.
- *S: Tekrar ayıklamayı (sensör, zaman) ile mi yapacaksınız?* → Hayır: B4'te ölçtük, aynı sensörün aynı milisaniyede farklı değerli ölçümleri var
  (330 bin grup). Tekrar = mesaj içeriğinin tamamı aynı (K-12).

### 7.6 5 saniyeyi nasıl tutturdum? (K-10b, B6 — 2 Ara)
**Basit anlatım:** A2'yi her T saniyede bir yoklama yapan bir nöbetçi gibi düşün. Bir sensör "son ölçümünden beri E saniye geçti" olunca
"sustu" diyor. Alarmın gecikmesi üç parçanın toplamı:
1. **E (eşik):** sağlam sensör de kısa süre sessiz kalabildiği için önce E kadar beklemek zorundayız.
2. **0…T (yoklama bekleme):** eşik aşıldığında nöbetçi o an bakmıyor olabilir; bir sonraki yoklamaya kadar bekleriz.
3. **~1 s (işleme):** yığını okuyup hesaplamak.

Eski ayar E = 4, T = 2 → en kötü 4 + 2 + 1 ≈ **7 s**. `dog1`'de 6,3 s görmemiz şans değil, tasarımın kendisiydi.

**Ne yaptım?**
- **Benzetim:** kaydettiğim 3 koşunun verisini (11 susma) yoklama anını 20 farklı yere kaydırarak yeniden oynattım (220 senaryo).
  Sağlam sensörlerde görülen en uzun sessizlik **2,15 s**; hiçbir senaryoda yanlış alarm yok.
- **Şaşırtıcı bulgu:** eşik 2,5 ile 3 tamamen aynı, 3,5 ile 4 de aynı. Çünkü üretici ölçümleri ~1 saniyelik paketlerle damgalıyor; "şimdi"
  saniye saniye ilerliyor. Yani 4 s eşik bize **1 s'ye mal oluyordu**, B4'teki "bedava" sonucu yanlıştı (benzetim hep aynı anı kullanıyordu).
- **Canlı ölçüm:** iki ayarı dog1 ile aynı düzende (A1 + A2 birlikte, tablolara yazarken) 25'er dk koşturdum:

| | Eski (T=2, E=4) | **Seçilen (T=1, E=3)** | Denenen (T=0,5, E=3) |
|---|---|---|---|
| Koşu ortası susma, en çok | 6,3 s | **4,4 s** | 3,5 s |
| Yanlış alarm | 0 | 0 | 0 |
| A1'in 2 s'yi aşan yığınları | %0,3 | %9 | %19 |

**Neden 0,5 s değil?** 1 s daha hızlıydı ama A2 aynı Spark'ta A1 ile işlemci paylaşıyor; A1'in taşan yığınları ikiye katlandı.
5 s zaten tutuyor; tepe yük (B8) için payı korudum.

**Kendi cümlem:** "Susan sensör alarmının gecikmesini eşik, bir sonraki yoklamaya kadar bekleme ve işleme süresi olarak üçe ayırdım. Eşiği 4 saniyeden
3 saniyeye indirdim: sağlam sensörlerde en uzun sessizlik 2,15 saniye, üretici de ölçümleri bir saniyelik adımlarla damgaladığı için 4 saniye bize
fazladan bir saniyeye mal oluyordu. Yoklamayı 2 saniyeden 1 saniyeye indirdim. Canlı ölçümde koşu ortasındaki susmalar en çok 4,4 saniyede ve
yanlış alarmsız yakalandı. Yarım saniyelik yoklama bir saniye daha kazandırıyordu, ama A1'in 2 saniyeyi aşan yığınlarını iki katına çıkardı;
tepe yükte bu payı korumak istedim."

**Soru-cevap:**
- *S: Eşiği 3 s yapmak yanlış alarmı artırmaz mı?* → 220 benzetim senaryosunda ve 2 canlı koşuda 0. Sağlam en uzun sessizlik 2,15 s → 0,85 s pay.
  Ama bu pay üretim hızına bağlı: sensörler daha seyrek gönderirse eşik de büyümeli.
- *S: Neden B4'te 4 s seçtin, sonra değiştirdin?* → B4'teki benzetimim başlangıç anını sabit tutuyordu; susmalar hep aynı ana denk geldi ve
  2,5–4 s aynı göründü. Başlangıç anını tarayınca 4 s'nin 1 s pahalı olduğunu gördüm ve düzelttim. (Ders: zamanlama benzetiminde faz taranmalı.)
- *S: Koşu başında susan sensör?* → Koşunun başından 5,4 s'de bulundu (eski ayarda 6,4 s). İşin açılışına özgü, bir kez olur.


## 8. Watermark deneyi (B6) — sunumdaki ana kararım (K-13, 2–3 Ara)

**Sorun basitçe:** Sensör ölçümü 10:00:00'da alıyor ama ölçüm bazen 10:02'de geliyor (ağ gecikmesi). Spark'ın "10:00–10:01 dakikasının
sayısı" gibi sonuçları ne zamana kadar açık tutacağına karar vermesi lazım. **Watermark** bu bekleme süresi: Spark o ana kadar gördüğü en yeni
olay saatinden W kadar geriye bir çizgi çeker. Çizginin gerisinde kalan ölçüm "çok geç" sayılıp atılır.
- Örnek (W = 2 dk): Spark en son 10:05:00 damgalı bir ölçüm gördüyse çizgi 10:03:00'tedir. Şimdi 10:02:59 damgalı bir ölçüm gelirse atılır.
- W kısa → çok ölçüm atılır (kayıp). W uzun → Spark daha çok şeyi hafızada tutar (bellek).
- Bizim A1 sorgusu update kipinde: sonuç her 2 s'de güncelleniyor. Bu yüzden uzun W **uyarıyı geciktirmiyor**, yalnız belleği büyütüyor.
  (Append kipinde olsaydı pencere ancak W geçince yazılırdı; o zaman W doğrudan gecikme olurdu.)

**Kart ne diyor:** olayların %15'i 30 s – 2 dk geç gelir; kayıp ≤ %0,1 olmalı.

**Deney — "bir kez kaydet, defalarca oynat":**
1. Üretici 15 dakika boyunca saniyede 2000 ölçüm gönderdi, **geç oranını kartın iki katı (%30)** yaptım (zor durumu sınamak için). Kafka hepsini sakladı.
2. A1'i bu **aynı** kayda her W için baştan çalıştırdım (yığın boyu canlıdaki gibi). Veri birebir aynı → farkı yalnız W yaratıyor.
3. İki yolu ayrı ölçtüm: **uyarı yolu** (2 s'lik yığınlar) ve **tablo yolu** (30 s'lik yığınlar, Delta'ya yazan).
4. Kaybı iki yoldan saydım: Spark'ın kendi "watermark yüzünden atıldı" sayacı ve tablodaki ölçüm toplamının W = 60 dk referansıyla farkı. İkisi tuttu.

| W | uyarı yolunda kaybolan | tablo yolunda kaybolan | Spark'ın hafızası (uyarı / tablo) |
|---|---|---|---|
| 30 s | %29,3 | %14,1 | 11 / 25 MB |
| 1 dk | %19,6 | %4,8 | 20 / 38 MB |
| 90 s | %9,7 | %0,03 | 32 / 60 MB |
| 2 dk | **%0,265** (4.646 ölçüm) | %0 | 51 / 73 MB |
| **2,5 dk** | **0** | **0** | **60 / 74 MB** |
| 3 dk | 0 | 0 | 71 / 125 MB |

1.754.528 ölçümün %29,99'u geç geldi; en geç olan **tam 120,0 s**.

**Ne öğrendim:**
- Uyarı yolunda kayıp basit hesapla birebir: W'den uzun geciken ölçümler kayboluyor (30 s → %30, 1 dk → %20, 90 s → %10).
- Tablo yolu daha az kaybediyor, çünkü 30 saniyede bir çalışıyor; geç ölçüme fiilen ~30 s fazladan süre tanınıyor.
- **2 dk tam sınır, pay yok.** 119–120 s geciken ölçümler çizginin öbür yanına düşüyor → uyarı yolunda %0,265, kartın %0,1 sınırının üstünde.
- **Kart oranında da ölçtüm (4 Ara, `k13b`):** geç oranı %14,97 iken 2 dk'da uyarı yolu yalnız 57 ölçüm attı (%0,003) — sınırın altında;
  2,5 dk'da yine 0. (Daha önce "~%0,13" diye tahmin etmiştim; ölçüm tahmini çürüttü, bu yüzden deftere ve rapora ölçülen sayı yazıldı.)

  | W | Geç oranı %30 (zor durum) | Geç oranı %15 (kart) |
  |---|---|---|
  | 2 dk | 4.646 ölçüm (%0,265) | 57 ölçüm (%0,003) |
  | 2,5 dk | 0 | 0 |

- *S: İki oranda kaç olay kaçırdınız?* → Yukarıdaki tablo. 2,5 dk'yı ikisinde de sıfır kayıp verdiği için seçtim; 2 dk kart oranında yetiyor ama payı yok.

**Seçimim: W = 2,5 dk.** (Eren, 3 Ara) *"Watermark'ı 2,5 dakika seçtim. Kartta geç ölçümler en çok 2 dakika gecikiyor, ölçümde de en büyük
gecikme tam 120 saniye çıktı. Aynı 15 dakikalık kaydı farklı watermark'larla yeniden oynattım. 2 dakikada tabloya yazan sorgu hiçbir şey
kaybetmedi ama uyarı sorgusu ölçümlerin %0,27'sini attı, çünkü sınırda hiç pay kalmıyordu. 2,5 dakikada iki yolda da kayıp sıfır; bedeli
birkaç on MB durum belleği, yığın süreleri değişmedi."*

**Soru-cevap:**
- *S: Watermark kaç, kartın hangi sayısından?* → 2,5 dk = kartın en büyük gecikmesi (2 dk) + 30 s pay.
- *S: Kaç olay kaçırdınız?* → 2,5 dk'da 1,75 milyon ölçümde **0**, üstelik geç oranı kartın iki katıyken. 2 dk'da 4.646.
- *S: Neden 3 dk değil?* → Ölçtüm: 3 dk kayıpta ek kazanç getirmedi, tablo yolunda belleği 74'ten 125 MB'a çıkardı.
- *S: Uzun watermark uyarıyı geciktirmez mi?* → Bizde hayır. Update kipinde uyarı ilk yığında çıkıyor; W yalnız ne kadar süre hatırlanacağını belirliyor.
- *S: Gecikme kartı aşarsa?* → 2,5 dk'yı aşan ölçümler atılır. Pay 30 s; kartın "en çok 2 dk" sözüne dayanıyor. Gerçek sistemde bu sayı izlenmeli.
- *S: Neden kayıt + oynatma, neden canlı değil?* → Canlıda her koşunun verisi farklı olurdu; aynı kaydı oynatınca farkı yalnız W yaratıyor.

## 9. Yeniden başlatma ve teslim garantisi (B7) — K-14
**Basit anlatım:** Akış işi çalışırken fişini çektim (kill -9), sonra aynı yerden yeniden başlattım. Tablodaki sonuç, hiç kesilmeyen
koşuyla **birebir aynı** çıktı: ölçüm kaybı yok, çift sayım yok. Konsoldaki uyarı ise kaybolmuyor ama bazen ikinci kez basılabiliyor.

**Benzetme — kitap ayracı:** Spark her yığında üç şey yapar: (1) sayfayı okur, (2) sonucu deftere (tabloya) yazar, (3) ayracı ilerletir
(checkpoint). (2) ile (3) arasında elektrik giderse, yeniden açıldığında aynı sayfayı bir kez daha okur ve deftere bir kez daha yazar.
- Deftere **"toplam 912"** diye **üzerine yazıyorsam** (MERGE), ikinci yazma hiçbir şeyi değiştirmez → **tam bir kez etkisi**.
- Deftere **"+912" diye ekliyorsam** (append), ikinci yazma sayıyı ikiye katlar → **çift sayım**.

**Kavramlar:**
- *En az bir kez (at-least-once):* hiçbir şey kaybolmaz ama bir şey iki kez gelebilir. Kafka + Spark checkpoint bunu verir.
- *Tam bir kez (exactly-once):* her şey bir kez sayılır. Bizde **tabloya etkisi** tam bir kez, çünkü yazma *idempotent* (iki kez yapmak bir kez yapmakla aynı).

**Nasıl ölçtüm:**
1. Kafka'ya sabit bir kayıt yazdım (2.000 mesaj/s, içine 2 arıza saldırısı × 10 sensör).
2. Aynı kaydı her koşuda yeniden oynattım → her koşu birebir aynı veriyi, aynı yığın sınırlarıyla gördü.
3. Kontrol koşusu hiç kesilmedi. Deney koşusunu 3 kez öldürdüm: rastgele bir anda · tabloya yazarken · yazma bitip ayraç ilerlemeden (en kötü an).
4. İki tabloyu satır satır karşılaştırdım.

**Sayılar (`kanit/b7/k14-sonuc-k14a.txt`):**
| | kayıp | çift | toplam ölçüm |
|---|---|---|---|
| Kontrol ↔ Kafka'daki kaynak | — | — | 925.222 = 925.222 (akış hiçbir şey kaybetmiyor) |
| **MERGE**, 3 × kill -9 | **0** | **0** | birebir aynı |
| Korumalı append (Delta işlem kimliği) | 0 | 0 | birebir aynı |
| **Korumasız append** (karşıt deney) | 0 | **200 satır** | **%19 fazla** |

- Öldürmelerden ikisi tam tabloya yazarken denk geldi → tabloda yarım yazma görünmedi, çünkü Delta'nın kaydı "ya hep ya hiç".
- Yeniden açılıp ilk tablo yazmasına kadar 29–47 s.
- İkinci kayıtla (`k14c`) tekrar: yine 0 kayıp, 0 çift.

**Konsol uyarısı (dürüst not):** Uyarı tabloya değil ekrana basılıyor; "bu sensörü zaten uyardım" listesi bellekteydi. Yeniden başlayınca liste
silindiği için aynı saldırı tekrar uyarıldı (20 saldırı → 40 uyarı; hiçbiri kaybolmadı).
- **Kararım (4 Ara):** A1 de açılışta tablodan "kimi uyarmıştım" bilgisini geri okusun (A2'nin yaptığı gibi).
- **Ölçtüm:** Uyarılar tabloya yazıldıktan sonra çökünce → 20 uyarı, **tekrar 0**. Uyarıdan sonraki ~30 s içinde çökünce (tablo henüz
  yazılmamış) → tekrar yine oluyor. Kalan sınır bu: tablo 30 s'de bir yazılıyor.

**Gerekçe (Eren, 4 Ara):** *"Teslim garantisini fişi çekerek ölçtüm. A1'i aynı kayıt üzerinde üç kez kill -9 ile öldürdüm: biri rastgele bir anda, biri tabloya yazarken, biri de yazma bitip checkpoint işlenmeden önce. Tablo, hiç kesilmeyen koşuyla satır satır aynı çıktı: kayıp sıfır, çift sayım sıfır, toplam ölçüm Kafka'daki kaynağa eşit. Bunu sağlayan, MERGE'in sayıyı eklemek yerine üzerine yazması. Aynı deneyi korumasız append ile yaptığımda aynı yığın iki kez eklendi ve toplam %19 şişti. Konsol uyarısı ise en az bir kez çalışıyor: kaybolmuyor, ama yeniden başlayınca tekrar basılabiliyordu. A1'e de A2'deki gibi tablodan geri okuma ekledim; uyarı tabloya yazıldıktan sonra gelen çökmelerde tekrar sıfıra indi."*

**A2 (susan sensör) yeniden başlatma (`kanit/b7/a2-sonuc-k14b.txt`):** Canlı akışta öldürdüm, 30 s kapalı tuttum, yeniden başlattım.
- Tablodan geri okuduğu hafıza 17,6 s eskiydi (tavan 30 s). Toplam kesinti 47 s.
- Yanlış alarm **0**. O sırada susmakta olan sensör için **ikinci alarm yok**; döndüğünü doğru gördü. Sonraki susmayı 4,1 s'de yakaladı.
- Sınır: kesinti sırasında başlayıp yine kesinti sırasında biten susmayı göremez.

**Hoca sorarsa:**
- *S: Teslim garantiniz ne?* → Kafka + Spark en az bir kez veriyor. Tabloya etkisi tam bir kez, çünkü MERGE üzerine yazıyor. 3 kez fişini çektim:
  kayıp 0, çift 0, toplam kaynağa eşit.
- *S: Yani exactly-once mı?* → Uçtan uca değil. Tablo tam bir kez; ekrandaki uyarı en az bir kez (kaybolmaz, nadiren tekrar eder).
- *S: MERGE olmasa ne olurdu?* → Ölçtüm: korumasız append'te aynı yığın iki kez eklendi, satırları toplayan biri %19 fazla sayardı.
- *S: Yazmanın tam ortasında ölürse?* → Delta'nın kaydı atomik: ya hiç yazılmamış ya tamamı yazılmış. İki öldürme tam bu ana denk geldi, iz yok.
- *S: Checkpoint silinirse?* → İş Kafka'nın başından yeniden okur (K-04). MERGE yine çift saymaz; ama uyarılar yeniden basılır.

## 10. Sistem nerede kırılır? (B8) — K-17 Kafka kesintisi, K-18 S3 yavaşlığı, K-19 tepe yük

### 10.1 Kafka'yı çalışırken kapattım (K-17)
**Basit anlatım:** Sensörler veri gönderirken Kafka'yı (mesaj defterini) kapattım, bir süre sonra yeniden açtım. 20 saniyelik kesinti
zararsızdı. 90 saniyelik kesintide sistem üç yerden kırıldı. Üçünü düzelttim, aynı deneyi tekrarladım: 90 saniyede de kayıp sıfır.

**Benzetme — postane kapanırsa:** Üretici, mektupları postaneye (Kafka) götüren kurye gibi. Postane kapalıysa kurye mektupları çantasında
bekletir (yerel kuyruk). Çanta 100.000 mektup alıyor; saniyede 2.000 mektupla doldu ve kurye 53,5. saniyede çöktü (ölçülen).
- Kitin kuryesi çanta dolunca **çantayı yere atıp gidiyordu** (program çöküyor, içindeki 100.000 mektup kayboluyor).
- Benim kuryem çanta dolunca **bekliyor** (geri basınç), çantası da daha büyük (500.000 mektup; hesapla ≈ 4 dakikalık veri). Her mektup için "teslim edildi" fişi alıyor.

**Kavramlar:**
- *Yerel kuyruk:* üreticinin, Kafka'ya henüz gidemeyen mesajları tuttuğu bellek.
- *Geri basınç (backpressure):* aşağısı yetişemiyorsa yukarının yavaşlaması/beklemesi — taşıp kaybetmek yerine.
- *Teslim raporu:* Kafka'nın "bu mesajı yazdım" onayı; kitte hiç sayılmıyordu, "toplam" satırı yalnız gönderilmeye çalışılanı sayıyordu.
- *LogAppendTime:* mesajın saatini Kafka basar (gerçek varış). Varsayılan CreateTime'da saati üretici basar → çantada bekleyen mektup
  "zamanında gelmiş" görünür (Kafka belgesindeki davranış; CreateTime ile kesinti deneyi yapmadım). Deneyde gerçek varışı ölçmek için konuyu LogAppendTime ile kurdum.

**Nasıl ölçtüm:** Üretici 2.000/s + A1 + A2 çalışırken 120. saniyede `docker compose stop kafka`, 20 s ya da 90 s sonra `start`.
Kayıp = üreticinin saydığı ölçüm − Kafka'daki ayrı ölçüm. Kafka'nın açılışı ~23 s sürdüğü için "20 s" kesinti üreticinin gözünde ~40 s.

**Sayılar (`kanit/b8/kesinti-k17*.txt`):**
| | 20 s kesinti | 90 s kesinti |
|---|---|---|
| **Önce** (kitin üreticisi) | kayıp **0** · sorgular bekledi · yanlış alarm 0 | üretici **53,5. s'de çöktü** → **100.000 mesaj kayıp** · A1/A2 **68. s'de (67,7 / 68,7) düştü, bir daha kalkmadı** · A2 **hiç alarm vermedi** |
| **Sonra** (düzeltilmiş) | kayıp **0** · A2 "⛔ hat sessiz" 10. s'de, "✅ döndü" 35 s sonra | kayıp **0** (583.844 = 583.844) · sorgular düştü ama **5,1 s'de kendini yeniden başlattı** · "⛔ hat sessiz" → "✅ döndü" 106 s · yanlış alarm 0 |

- 20 s'yi `acks=0` ile de koştum (tek koşu): **1 ölçüm sessizce kayboldu** (acks=all ile üç koşuda 0). K-07'deki "acks=all'un faydasını B8'de göstereceğim" sözü.
- Kuyrukta bekleyip geç gelen 207.045 ölçümün hiçbiri watermark'a takılmadı — bu, benim analiz betiğimdeki **benzetim** (Spark'ın kendi sayacı değil). Yorumum: kesinti sırasında veri gelmediği için watermark da durdu.
- 90 s'lik kesintide bir sensör **gerçekten sustu**; A2 onu Kafka döner dönmez yakaladı (son ölçümünden 52,7 s sonra — kesinti tespiti geciktirdi).

**Neden 68. saniyede düşüyordu?** Docker, durdurulan Kafka konteynerinin adını ağdan kaldırıyor; Spark "kafka" adresini bulamayınca
sorguyu hata ile bitiriyor. (A'nın S3 deneyinde de aynısı: `UnknownHostException: s3`.)

**Üç düzeltme:** (1) üretici: bekle + teslim fişi + 500.000 kuyruk · (2) A1/A2: sorgu düşerse 5 s sonra aynı yerden (checkpoint) yeniden başla
— B7'de ölçtüğüm gibi kayıp/çift yok · (3) A2: 10 s hiç veri gelmezse **tek** "⛔ veri hattı sessiz" alarmı (200 sensör alarmı değil).

**Ağ kopması ↔ sensör susması (Z11 satırı):** A2'nin saati olay saati. Hat koparsa saat durur → hiçbir sensör "sustu" sayılmaz (doğru),
ama hat tümden durunca A2 sessiz kalıyordu. Şimdi duvar saatine bakan ayrı bir alarm "hat sessiz" diyor. Hat dönünce biriken ölçümler gelir;
o arada gerçekten susan sensör yine yakalanır.

**Gerekçe (Eren, 4 Ara):** *"Kafka'yı çalışırken kapattım. Yirmi saniyelik kesinti zararsızdı: üretici bekletti, hiçbir ölçüm kaybolmadı. Doksan saniyede sistem üç yerden kırıldı: üretici elli dördüncü saniyede çöktü ve yüz bin mesaj kayboldu, Spark sorguları altmış sekizinci saniyede düştü ve bir daha kalkmadı, A2 de hiç ses çıkarmadı. Üç düzeltme yaptım ve aynı deneyi tekrarladım: doksan saniyelik kesintide kayıp sıfır, sorgular beş saniyede kendini yeniden başlattı, A2 ise iki yüz sensör için alarm vermek yerine tek bir 'veri hattı sessiz' uyarısı verdi."*

**Hoca sorarsa:**
- *S: Kafka çökerse ne olur?* → 20 s'de hiçbir şey. 90 s'de kitin üreticisi çöküyordu (100.000 mesaj); düzeltmeden sonra kayıp 0.
- *S: acks=all ne işe yaradı?* → Aynı kesintide acks=0 ile 1 ölçüm kayboldu, acks=all ile 0. Çantadaki (kuyruktaki) mesajı ise acks korumaz; onu geri basınç korudu.
- *S: Kuyruğu sonsuz büyütseydin?* → Bellek biter; ayrıca üretici kütüphanesi 5 dk'dan uzun bekleyen mesajı varsayılan olarak düşürür (belgeden). 500.000 mesaj hesapla ≈ 4 dk ≈ 71 MB; daha uzun kesintide artık sayıp yazıyoruz, sessiz kayıp yok.
- *S: Üretimde ne yapardın?* → Kafka'yı 3 düğüm (replika 3, min.insync 2) — tek düğüm düşse hat durmaz (öneri; kitte tek düğüm, ölçmedim). Sorguları bir yönetici (ör. Kubernetes) yeniden başlatır.
- *S: Yeniden başlayınca çift sayım?* → Aynı checkpoint'ten devam; B7'de kill -9 ile ölçtüm: kayıp 0, çift 0.

### 10.2 A1'in yığını 1 s yerine 12 s sürmeye başladı (K-18)
**Basit anlatım:** Deney sırasında A1'in her 2 saniyelik işi 12 saniye sürmeye başladı — uyarı 5 saniyeyi tutamazdı. Suç kodumuzda değil,
Spark'ın S3'e dosya yazma alışkanlığındaydı. Tek bir ayarla 12 saniyeden 1 saniyenin altına indi.

**Benzetme — klasör etiketleri:** S3'te gerçek klasör yok; boş klasörü göstermek için "klasör/" adlı boş bir etiket konur. Spark her dosya
yazdıktan sonra, "artık klasör boş değil" diye üstteki bütün etiketleri sökmeye çalışıyor. Sekiz işçi aynı anda aynı etiketleri sökmeye
kalkınca SeaweedFS'te birbirini bekletiyorlar.

**Nasıl buldum (her adım bir ölçüm, `kanit/b8/s3a-tani.txt`):**
1. Checkpoint yerel diskte → yığın 0,8 s (hızlı). S3'te → 12 s. → sorun S3'e yazmada.
2. Konu ayarı (LogAppendTime)? Değil — iki ayarda da 0,8 s.
3. "Eski deney dosyaları birikti" varsayımı: 16.951 nesneyi sildim → **hâlâ 12 s.** Varsayım çürüdü.
4. Tek tek S3 istekleri hızlı (2–29 ms). Ama 8 iş parçacığı **aynı anda** yazınca işlem başına **511 ms**; etiketleri sökmeyince **43 ms**.

**Karar:** `spark-defaults.conf`: `fs.s3a.directory.marker.retention=keep` (etiketleri sökme). Ekibin bütün Spark işleri için.
Alternatifler: dosyaları silmek (ölçüldü, işe yaramadı) · checkpoint'i yerel diske almak (hızlı ama konteyner silinince checkpoint gider, B7'nin garantisi bozulur).

**Gerekçe (Eren, 4 Ara):** *"A1'in iki saniyelik yığınları bir anda on iki saniye sürmeye başladı. Sebebi kodumuz değil, Spark'ın S3 bağlantısıydı: her dosyadan sonra üst klasörlerin işaretini silmeye çalışıyor ve sekiz paralel yazma SeaweedFS'te birbirini bekletiyor. Tek ayarla bu silmeyi kapattım; işlem başına süre 511 milisaniyeden 43'e, A1'in yığını 12 saniyeden bir saniyenin altına indi. Önce deney artıklarını sildim ama hiçbir şey değişmedi, yani sorun birikim değildi."*

**Dürüst not:** B5–B7'de aynı ayarla yığınlar 2–3 s idi; o gün neden 12 s'ye çıktığını bilmiyorum (S3 konteyneri önceki gece zorla kapanmıştı).

**Hoca sorarsa:** *S: Neden checkpoint'i yerel diske almadın?* → Hızlı olurdu ama konteyner silinince checkpoint de gider; "kayıp 0 / çift 0" S3'teki checkpoint'e dayanıyor.
· *S: Etiketler kalınca zararı?* → S3'te boş "klasör/" nesneleri kalır; veri etkilenmez.

### 10.3 Hızı iki katına çıkardım: ilk kırılan uyarı süresi oldu (K-19)

**Basit anlatım:** Bir postaneye iki kat mektup gelince depo dolmadı (bellek yetti), ama gişedeki memur
mektupları zamanında ayıklayamadı: kuyruk uzadı. Memurun her mektupta yaptığı gereksiz bir işi
("bu mektup daha önce geldi mi?" kontrolü — uyarı için gereksiz, kayıt için gerekli) gişeden aldım,
arka odadaki kayıt memuruna bıraktım. Kuyruk yine kısaldı.

**Ne yaptım:**
- Kartın hızıyla (1 üretici) ve iki katına yakın hızla (2 üretici) yaklaşık 28'er dakika koştum.
- Her koşuda A1 ve A2 gerçek ayarlarla çalıştı; 10 sensöre iki kez arıza enjekte ettim.

| | Kart hızı (1.896/s) | **Tepe (3.697/s)** | **Tepe + düzeltme (3.695/s)** |
|---|---|---|---|
| A1: 20 atağın kaçı ≤ 5 s · en kötüsü | 20/20 · 3,84 s | **10/20 · 5,74 s** | **20/20 · 4,30 s** |
| A1: süresine sığmayan 2 s'lik yığın | %0,8 | **%41** | %8 |
| A2 susan sensör (en kötü) | 4,1 s | 4,4 s | 4,3 s |
| Spark belleği (en çok) | 4,46 GiB | 4,50 GiB | 4,38 GiB |
| Kayıp / sorgu düşmesi | 0 / 0 | 0 / 0 | 0 / 0 |

**Kavramlar:**
- *Tepe yük:* kart, normal hızın iki katına çıkan anlar olacağını söylüyor (4.000/s). Benim ulaşabildiğim 3.697/s oldu (kartın 1,85 katı),
  çünkü tek Python üreticisi ~1.900/s veriyor. Raporda "4.000" değil, ölçtüğüm hız yazıyor.
- *Yığının süresine sığmaması:* Spark 2 saniyede bir yığın başlatıyor; yığın 2 saniyeden uzun sürerse bir sonraki geç başlıyor ve
  gecikme birikiyor. Atak böyle bir ana denk gelince uyarı 5 saniyeyi aştı.

**Düzeltme:** Uyarı yolunda tekrar ayıklama yok, tablo yolunda var.
- Tekrarlar (%0,2) uyarı kararını değiştirmiyor; bunu B5'te ölçmüştüm (sıçrama 3.459 ↔ 3.454).
- Kayıtlı sayılar tabloya ayıklanarak yazılmaya devam ettiği için değişmedi.

**Bedeli:** Kafka'ya yazabilen biri aynı anormal mesajı tekrarlayarak sahte uyarıyı biraz daha kolay tetikleyebilir.
Ama 15 farklı sahte mesaj da basabilirdi; asıl koruma Kafka'ya yazma yetkisi (kitte güvenlik kapalı).

**Gerekçe (Eren, 4 Ara):** *"Tepe yükte A1'in uyarısı yirmi atağın onunda beş saniyeyi aştı, en kötüsü 5,74 saniye. Sorun bellek değil
işlem süresiydi. Uyarı yolundan tekrar ayıklamayı kaldırdım, çünkü daha önce ölçmüştüm: tekrarlar uyarı kararını değiştirmiyor. Aynı hızda
yirmi atağın yirmisi en çok 4,30 saniyede yakalandı; süresine sığmayan yığınlar %41'den %8'e indi. Tabloya yazan yol ayıklamaya devam ettiği
için kayıtlı sayılar değişmedi. Bedeli, Kafka'ya yazabilen birinin aynı mesajı tekrarlayarak sahte uyarıyı biraz daha kolay tetikleyebilmesi."*

**Hoca sorarsa:**
- *S: Sistem nerede kırılıyor?* → Bellek değil, A1'in uyarı yığınının işlem süresi. Kartın 1,85 katında 2 s'lik yığınların %41'i taştı.
- *S: Tek koşuyla mı karar verdin?* → Her ayar bir tam koşu (20 atak). Yarım kalan ilk deneme (k19d) de aynı yönü gösterdi: aynı sürede taşan yığın 75 → 22.
- *S: Daha da artarsa?* → Ölçtüm (3 üretici, 5.575/s = kartın 2,8 katı): yeni ayarla uyarılar 14 dakika yetişti, sonra A1'in Java belleği
  (1 GB) doldu ve A1 tümden kapandı; ikinci atak hiç yakalanmadı. A2 ayakta kaldı. Yani ikinci kırılma noktası bellek, ama kitin belleği
  değil (5,6 / 6,6 GiB), A1 sürecine ayrılan 1 GB. Çözümü (2 GB ya da RocksDB durum deposu) ölçmedim; raporda öneri olarak yazıyor.
- *S: Başka ne denedin?* → Seçenekler: Spark paralelliğini artırmak, trigger'ı 1 s yapmak, ya da sınırı belgelemek. En ucuz ve
  ölçümle desteklenen bu olduğu için önce bunu ölçtüm.

## 11. Canlı gösterim senaryosu (5–7. dk)

> **Ekran kaydı (B9) adım adım:** `is/gosterim/KAYIT-REHBERI.md` (7 Ara). Dikkat: A1 aynı sensöre 10 dk'lık rapor penceresinde bir kez
> uyarır; prova ile kayıt (ya da iki çekim) arasında saatin bir sonraki :x0 sınırını bekle.
>
> **Durum (7 Ara): prova edildi + ekran kaydı alındı.** Elle prova 20:33 UTC; kayıt otomatik betikle iki çekim (20:58 ve 21:04 UTC),
> resmî olan çekim 2: `kanit/b9/b9-gosterim-kaydi.mp4`, **82,7 s** (Drive'a yüklenecek). Sayılar `kanit/b9/b9-ozet.txt`'ten, **tek koşu**.

### 11.0 Ekran kaydında ne var? (B9 — yedek kaleci)
**Basit anlatım:** Canlı gösterim aksarsa bu 83 saniyelik videoyu açıp üstüne konuşacağım. Ekran dörde bölünmüş: sol üstte A1 (normal
dışı sensör), sol altta A2 (susan sensör / veri hattı), sağ üstte üretici (saniyede 2.000 ölçüm), sağ altta komutların yazıldığı terminal.

Videodaki saniyeler hesap: günlükteki zaman damgası − kayıt başı (`kayit-bas`).

| Videoda (sn) | Ne oluyor | Ekranda | Söylediğim |
|---|---|---|---|
| 0–9 | Veri akıyor | Üretici bölmesinde `olay gönderildi` | "Saniyede 2.000 ölçüm Kafka'ya akıyor; A1 ve A2 sessiz, çünkü her şey normal." |
| 4–6 | Arıza komutu | `bash is/gosterim/ariza_simdi.sh`; atak 9,4. sn'de başlar | "10 sensöre toplu veride ölçtüğüm arıza atağını basıyorum." |
| 11,8 | A1 uyarır | **10 satır** `⚠ … normal dışı` tek yığında | "Atak başladıktan **2,43 saniye** sonra 10 sensörün 10'u uyarıldı; kart sınırı 5 saniye." |
| 15,8 | A2 bir sensörü yakalar | `🔇 sensor-095 SUSTU · son ölçümden 3.6 s sonra` | "Bunu ben yapmadım: bu sensör gerçekten sustu. A2 3,6 saniyede yakaladı." |
| 44,1 → 54,2 | Kafka kapanır | `docker compose stop kafka` → 54,2. sn'de A2'de **tek** `⛔ veri hattı sessiz` | "Kafka'yı kapattım. 200 ayrı alarm yerine tek satır: sensörler değil hat sustu." |
| ~56 → 72,2 | Kafka açılır | `docker compose start kafka` → 72,2. sn'de `✅ veri hattı döndü · 29.1 s` | "Kafka dönünce sistem kendiliğinden toparlandı." |
| ~78 | Üretici durur | `✓ teslim: … teslim hatası 0 · … (kayıp) 0` (kayıt 82,7. sn'de biter) | "Kesintide gönderilen ölçümler üreticinin kuyruğunda bekledi; kayıp sıfır." |

**Teknik ayrıntı:** Kaydı `is/gosterim/kayit_baslat.sh` başlatır; aynı komutları (§11 tablosu) bir betik sırayla çalıştırır ve `ffmpeg`
masaüstünü kaydeder. Ekranda Spark'ın `WARN`/`ERROR` ve Parquet bilgi satırları süzülür; tam günlükler `kanit/b9/cekim2/` altında.
Üretici bölmesindeki `rdkafka … FAIL … Connection refused` satırları süzülmedi: Kafka kapalıyken üreticinin bunu gördüğünün kanıtı.

**Ölçülen sayılar (çekim 2, tek koşu):** tespit 2,43 s (hesap: A1 uyarı anı − atak başı, `cekim2/gosterim-uyari.csv` ↔ `gosterim-ataklar.csv`);
ekrandaki "Kafka'dan 0.71 s sonra" = son ölçümün Kafka'ya varışından uyarıya işlem süresi; hat sessiz eşiği 10 s (ekranda 10.4 s);
veri boşluğu 29,1 s; teslim hatası 0, kayıp 0 (434.627 onaylı mesaj). Çekim 1 de aynı sonucu verdi (tespit 2,32 s, boşluk 28,1 s),
yerleşimi bozuk olduğu için yedekte.

**Hoca sorarsa:**
- *"Bu video gerçek mi, montaj mı?"* → Tek parça, kesintisiz kayıt; yalnız başı ve sonu kırpıldı. Her satırın tam günlüğü ve zaman
  damgası `kanit/b9/cekim2/`'de; videodaki sayılar günlüklerle birebir aynı.
- *"Kaydı neden bir betik aldı?"* → Elle provada Kafka'yı geç açınca boşluk 93 s oldu, kayıt uzadı. Betik, A2 `⛔` basar basmaz Kafka'yı
  açtı; komutlar canlı gösterimdekiyle aynı.
- *"sensor-095 neden sustu?"* → Veride gördüğümüz desen: B4'te akışta 3 gerçek susma ölçtüm, her biri ~5 dk ve yuvarlak 5 dk sınırında
  başlıyor (sensor-019 19:25, -114 19:30, -076 19:40). sensor-095'in son ölçümü 21:04:59, yani o da tam 21:05 sınırında sustu.
  Sağlıklı sensörde en uzun boşluk 2,04 s; A2 eşiği 3 s. A2'nin asıl işi tam bu.

> Önceki durum notu (4 Ara): senaryo yazıldı, henüz prova edilmedi.

**Basit anlatım:** İki dakikada iki şey göstereceğim:
1. Bir arıza başlatıyorum; sistem 5 saniye dolmadan uyarıyor.
2. Kafka'yı fişten çekiyorum; sistem 200 sensörün hepsi için "sustu" diye bağırmak yerine tek bir "veri hattı sessiz" uyarısı veriyor.
   Kafka dönünce kendiliğinden toparlanıyor.

**Sunumdan ~10 dk önce (sahne dışı):**
```bash
bash is/gosterim/hazirla.sh        # kit ayakta mı, K-18 ayarı yerinde mi; Kafka konusu + checkpoint + A2 hafızası sıfırlanır
# Terminal 1 — A1:
docker compose exec spark spark-submit is/akis/a1_anomali.py --yazma-isareti yok   # ✎ deney işaretleri ekranı kirletmesin
# Terminal 2 — A2:
docker compose exec spark spark-submit is/akis/a2_susan.py
# Terminal 3 — veri (A1 ve A2 "hazır" yazdıktan sonra):
docker compose exec araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000
```
- Ekran düzeni: solda A1, sağda A2, altta küçük bir komut terminali (terminal 4).
- İlk 1–2 dakikada A2 koşu başındaki susan sensörleri basar (sensor-001 hiç göndermiyor). Bu normaldir; sahneye çıkmadan önce ekranı temizle (`clear`).

**Sahnede (zaman / komut / ekranda ne görünür / ne söylerim):**

| Zaman | Komut (terminal 4) | Ekranda | Söylediğim |
|---|---|---|---|
| 0:00 | — | A1 ve A2 her 1–2 s'de bir yığın işliyor | "Saniyede 2.000 ölçüm akıyor; A1 normal dışı sensörü, A2 susan sensörü arıyor." |
| 0:15 | `bash is/gosterim/ariza_simdi.sh` | ~3 s içinde A1'de 10 satır: `⚠ yığın …: sensor-05x normal dışı · oran %3x` | "Toplu veride ölçtüğüm arıza atağını 10 sensöre basıyorum. Kartın sınırı 5 saniye; 40 atakta en kötü 3,67 saniye ölçtüm." |
| 0:45 | `docker compose stop kafka` | ~10 s sonra A2'de **tek** satır: `⛔ veri hattı sessiz` (200 ayrı "sustu" yok) | "Kafka'yı kapattım. Sensörler susmadı, hat sustu. A2 'şimdi'yi duvar saatinden değil verinin kendisinden aldığı için bunları ayırıyor." |
| 1:05 | `docker compose start kafka` | Kafka ~25 s'de açılır; A1/A2'de `⛔ sorgu düştü` / `↻ sorgu yeniden başladı` görülebilir, sonra A2'de `✅ veri hattı döndü · … s` | "Üretici bu sürede ölçümleri kendi kuyruğunda bekletti. 90 saniyelik kesintide bile kayıp sıfır ölçtüm; sorgular 5 saniyede kendini yeniden başlattı." |
| 1:50 | (isteğe bağlı) üretici terminalinde Ctrl+C | `✓ teslim: Kafka onayladı N mesaj · teslim hatası 0 · kapanışta kuyrukta kalan (kayıp) 0` | "Her mesajın teslim fişi var; kayıp satırı sıfır." |

**Ölçülmüş dayanaklar** (sahnede söylenen her sayı):
- 3,67 s: `enj2`, 40/40 atak (K-09e).
- "Hat sessiz" 10 s'de, 20 s'lik `stop` sonrası "döndü" 35,3 s'de: `k17e`.
- 90 s kesintide kayıp 0 ve yeniden başlatma 5,1 s: `k17f` (K-17).

**Aksarsa (yedek):**
- Uyarı 5 s'de gelmezse ya da A1 yığınları 10+ s sürüyorsa: büyük olasılıkla K-18 ayarı görünmüyordur (`hazirla.sh` söyler). Söyle: "Bu, B8'de bulduğum S3 yavaşlığı; ayarı şu satır." Ekran kaydına geç.
- Kafka 60 s'de açılmazsa: ekran kaydına geç. Kafka kendiliğinden döner, sorgular da yeniden başlar; bunun kanıtı `kanit/b8/k17f-deney.log`.
- Her şey çökerse: 60–90 sn ekran kaydı (B9; Eren kaydeder; aynı sahne sırası).

**Hoca sorarsa:**
- *"Bu enjeksiyon gerçek mi?"* → Atağın oranı ve sapmaları toplu veriden ölçüldü (sıçrama payı %50,5). Zamanlamasını ben seçiyorum, çünkü gerçek atak günde bir kez geliyor.
- *"Kafka kapalıyken gelen ölçümler ne oldu?"* → Üreticinin kuyruğunda bekledi, Kafka dönünce gönderildi. Teslim satırında hata 0.

## 12. Diğer rollerden bilmem gerekenler (sorular bana da gelebilir)
- **A (toplu/depolama):** T1 = sıcaklık, nem ve titreşimin gün içinde bölgelere göre değişimi · T2 = anomali ve veri kaybı
  oranının sensör modeli ve kurulum yılına göre karşılaştırması. Ham JSON 430,6 MB, Parquet 45,2 MB
  (A satır sayılarını eşitleyip yeniden ölçecek). [A'nın kararları geldikçe eklenecek]
- **Ortak:** "Anomali" tanımı akışta (A1) ve toplu tarafta (T2) aynı eşik tablosundan geliyor → iki taraf tutarlı.
- **C (temizleme, servis, pano):** Z10: tekrarları ve eksik/hatalı kayıtları ayırıp temiz veriyi tarih bölümlü Parquet'e yazdı
  (JSON → Parquet %81 küçülme). Z6: özetleri MongoDB'ye koydu, 1.000 sorguda p99 0,46 ms. Pano `http://localhost:8000`, benim akış
  tablolarımı (`akis_iot_a1/_a2`) okuyup gösteriyor. (C'nin sayıları K-15 sonrası yeniden üretilecek.)

## 13. Ekipte sayılar neden tutmuyordu? (K-15) — "aynı tarif, farklı gün"
**Basit anlatım:** Kitin veri üreticisi, verinin 14 gününü "bugünden geriye" sayıyor. Ben veriyi 24 Kasım'da ürettim, C başka bir gün.
Aynı grup kodunu kullandık ama farklı veri çıktı: bende 6.050 tekrar kayıt, C'de 6.030.

**Benzetme:** Aynı sırada dizilmiş bir zar dizisi düşün (grup kodu bunu belirliyor). Her olay bu diziden sırayla zar çekiyor. Arıza
saati takvim tarihinden hesaplanıyor; arıza saatine düşen bir olay fazladan zar çekiyor. Tarih değişince arıza başka saate düşüyor,
fazladan zarlar başka yerde çekiliyor ve o andan sonra herkesin eline başka zar geliyor. Ayrıca bütün zaman damgaları bir gün kayıyor.

**Teknik ayrıntı:**
- `uretici.py` toplu üretim: `bitis = datetime.now()` (UTC gece yarısı), günler = bitiş − 14 … bitiş − 1.
- Arıza saati = `crc32("YYYY-AA-GG" + tuz) % 24` → tarihe bağlı.
- Önce yöntem farkından şüphelendim. Ölçtüm: bizim veride Spark `dropDuplicates`, DuckDB `DISTINCT` hepsi 6.050 veriyor. Yani fark veride.
- Çözüm: üreticiye `--son-gun 2026-11-23` seçeneği ekledim (varsayılan davranış değişmedi).

**Ölçülen sayı:** Eski 24 Kas verisini yedekledim, yeni seçenekle yeniden ürettim, her günün satırlarını sıralayıp sha256 aldım:
**14 günün 14'ü birebir aynı.** Artık herkes (hoca dahil) README'deki tek komutla aynı 3.000.000 kaydı alıyor.

**Hoca sorarsa:**
- *"Kiti neden değiştirdiniz?"* → Varsayılanı değiştirmedim, sadece tarih sabitleme seçeneği ekledim; README'de "Kitten farklarımız" tablosunda.
- *"Ben şimdi çalıştırsam sizin sayıları alır mıyım?"* → `--son-gun 2026-11-23` verirseniz evet, birebir.

## 14. Kendi kodumda bulduğum hata (eşik tablosu) — "hata bulup ölçmek"
**Basit anlatım:** Eşik tablosunu hesaplarken tekrar kayıtları silmek istedim ama silme işlemini yanlış sütunlarla yaptım. Gerçekte farklı
olan ama bölgesi, saati ve değerleri tesadüfen aynı olan 4.696 ölçümü de silmişim.

**Örnek:** Marmara'da saat 14'te iki farklı sensör aynı anda 25,14 °C, %47,9 nem, 0,071 titreşim ölçmüş olabilir. Bunlar iki gerçek ölçüm.
Ben sadece (bölge, saat, değerler) sütunlarına bakarak "aynı" dediğim için birini attım. Doğrusu: önce bütün satıra bakıp tekrarı silmek
(sensör ve zaman dahil), sonra sütun seçmek.

**Ölçülen etki:** 168 bölge×saat hücresinin birkaçında eşik çok az değişti (medyan en çok 0,01 °C; dağılım en çok %3).
Sıcaklık anomalisi sayısı **11.926 → 11.926, hiç değişmedi.** Düzelttim, tablo yeniden yazıldı.

**Hoca sorarsa:** *"Hiç hata yaptınız mı?"* → Evet; bulduk, etkisini ölçtük, defterde duruyor (K-09a düzeltme notu).

## 15. Pano benim tablolarımı nasıl okumalı? (Delta okuma) — K-11 hazırlığı
**Basit anlatım:** Delta tablosu bir klasör + bir "içindekiler" defteri (`_delta_log`). Bir satırı güncellediğimde eski dosya silinmiyor,
deftere "bu dosya artık geçersiz" diye not düşülüyor. Klasördeki bütün `.parquet` dosyalarını doğrudan okuyan, eski satırları da görür.

**Ölçülen:** Küçük bir tabloya iki kez üzerine yazdım. Spark ve DuckDB `delta_scan` **100** satır görüyor (doğru). Klasördeki
`*.parquet` dosyalarını düz okuyan **200** satır görüyor (eski sürüm dahil). A1 her yığında MERGE ile güncellendiği için (K-09b) bu
fark bizim tabloda kesin ortaya çıkar → C'nin panosu `delta_scan` kullanmalı.

**Hoca sorarsa:** *"Panonuz neden eski uyarı göstermiyor?"* → Delta'yı defteriyle birlikte okuyoruz; düz Parquet okumanın neden yanlış
olduğunu ölçtük (200 ↔ 100).
- **C (servis/pano/kalite):** [eklenecek]

## 16. Akış sonuçları tabloya nasıl yazılıyor? (B5 — K-11b, K-11c)

### 16.1 A1 tablosunda bir satır ne anlatıyor? (K-11b)
**Basit anlatım:** Spark her sensöre 10 saniyede bir, "son 1 dakika" penceresinden bakıyor. Bu, günde 1,7 milyon küçük pencere demek;
panoya bunların hepsi yazılmaz. Panoda her sensör için **10 dakikada bir satır** var. Satırda iki sayı duruyor:
- **10 dakikanın toplamı** (`deger`): "Bu 10 dakikada sensörün ölçümlerinin yüzde kaçı sıçramaydı?"
- **En kötü dakika** (`en_kotu_dk_oran`): "Alarmı tetikleyen dakikada oran neydi?"

**Örnek (gerçek satır):** sensor-050, 10:30–10:40 → 10 dakikada 6.106 ölçümün 314'ü sıçrama (%5,14); en kötü dakikada 865 ölçümün 301'i (%34,8). Alarm: var.

**Neden ikisi birden? (ölçtüm, `k11b`, 600 satır):**
- Yalnız en kötü dakikayı yazsaydım, **sağlam sensörlerin satırlarının %24'ü %1'in üstünde** görünecekti (en çok %4,08) ama alarm yok. Panoya bakan
  biri "%4 yazıyor, neden alarm yok?" derdi. Nedeni: kural "oran > %1 **ve** en az 15 sıçrama"; sağlam sensör bir dakikada en çok 10 sıçrama yapıyor.
- 10 dakikalık toplamda sağlam sensörler en çok **%0,56**, alarmlı satırlar en az **%5,08** → arada büyük boşluk, pano kendiliğinden doğru okunuyor.
- En kötü dakika da kalıyor, çünkü alarmın **neden** çıktığını o gösteriyor.

**Teknik ayrıntı:** A1'de iki sorgu var: `alarm` (1 dk kayan pencere) ve `sayim` (10 dk sabit pencere). Kayan pencereler üst üste bindiği için
10 dakikalık toplam onlardan toplanamıyor; bu yüzden ayrı sorgu. İkisi aynı Delta tablosuna MERGE ile yazıyor; Delta'da aynı anda iki MERGE
çakışacağı için yazmalar bir kilitle sıraya giriyor. Tablodaki değerleri çevrimdışı hesapla karşılaştırdım: birebir aynı.

**Hoca sorarsa:**
- *"Satırda %5 yazıyor, eşiğiniz %1 değil miydi, neden alarm bu kadar geç değil?"* → Eşik 1 dakikalık pencerede. %5'lik 10 dakika, içinde
  %34'lük bir dakika olduğunu gösteriyor; o dakika da satırda yazıyor.
- *"Neden yalnız alarmları yazmadınız?"* → O zaman pano "bu sensör sağlam" ile "bu sensörden veri gelmedi"yi ayıramazdı.

### 16.2 A2 tablosu ve işin hafızası (K-11c)
**Basit anlatım:** A2 tablosu 200 satırlık bir **yoklama listesi**: her sensörün son görüldüğü an, şu an susuyor mu, kaç saniyedir susuyor.
Bu liste aynı zamanda işin **hafızası**: iş kapanıp açılınca kimin ne zamandır sustuğunu bu listeden hatırlıyor.

**Benzetme:** Nöbetçi öğretmen yoklamayı kafasında tutarsa nöbet değişiminde unutulur; deftere yazarsa yeni gelen defterden devam eder.

**Ölçülen:** İşi iki kez arka arkaya çalıştırdım. İkinci açılışta "200 sensörün son görülmesi, 1 susan geri okundu" yazdı; aynı susma için
**ikinci alarm çıkmadı**.

**Neden geçmiş kaydı (her susma ayrı satır) değil?** Soru "şu an susan sensör". Geçmiş kaydı "şu an"ı dolaylı verir ve hafıza için ayrı
bir tablo daha gerektirirdi. Gerekirse bu tablonun üstüne eklenebilir.

**Hoca sorarsa:** *"İş çökerse susan sensörü unutur mu?"* → Hayır, hafıza Delta'da; denedik (200/200, tekrar alarm yok). Çökme deneyi B7'de.

### 16.3 Aynı mesaj iki kez gelirse? (K-12 — tekrar ayıklama)
**Basit anlatım:** Üretici bazı mesajları iki kez gönderiyor (%0,2). Mesajlarda "olay numarası" yok, yani "bu mesajı gördüm mü?" sorusunu
mesajın kendisinden cevaplamak gerekiyor. Her mesajın **parmak izini** (8 baytlık özet) alıp olay saatiyle birlikte hatırlıyorum; aynı parmak
izi tekrar gelirse atıyorum.

**Benzetme:** Kapıdaki görevli gelenin kimliğinin fotokopisini değil, kimlik numarasını deftere yazar — aynı kişi ikinci kez girerse anlar ve defter dolmaz.

**Ölçülen (1,17 milyon mesaj):**
- Atılan tekrar: **2.351** (%0,201) → kalan **1.169.819**, üreticinin "gönderdim" dediği sayının **tam kendisi**.
- "Sensör + zaman" anahtar olsaydı **128.146 gerçek ölçüm** (%11) atılacaktı — aynı milisaniyede aynı sensörden farklı değerler var.
- Tekrarlar hep **arka arkaya** geliyor (ardışık ofset, en çok 1 ms arayla) → kısa süre hatırlamak yetiyor.
- Alarm kararına etkisi neredeyse sıfır (oran 0,0002 puan değişti) ama sayılar doğru olsun diye ayıklıyorum.
- Akışta da aynısı çıktı: tabloya yazılan toplam, çevrimdışı ayıklanmış sayıyla birebir (1.169.357).

**Hoca sorarsa:** *"Idempotent üretici varken neden tekrar?"* → Idempotent üretici ağ hatasındaki yeniden denemeyi önler; uygulama aynı
olayı iki kez gönderirse Kafka bunları iki ayrı mesaj sayar. Bu yüzden ayıklama tüketici tarafında (Spark'ta).

### 16.4 Uyarı ile kayıt neden ayrı? (K-11a — hızlı yol / kayıt yolu)
**Basit anlatım:** Uyarı (alarm) her 2 saniyede bir çıkıyor. Panonun okuduğu tablo ise 30 saniyede bir güncelleniyor. İkisini ayırdım.

**Benzetme:** Hastanede monitör alarmı anında öter; hemşire hasta dosyasına notu birkaç dakikada bir yazar. Dosyaya yazmak alarmı geciktirmez.

**Neden? (ölçtüm):**
- Her 2 saniyede tabloya yazınca bir yığın **1,2 saniyeden 17 saniyeye** çıktı → uyarı 5 saniyeyi tutamazdı.
- Akış dışında tek bir küçük tablo yazması bile 1–1,3 saniye → "hızlandırırız" seçeneği de sığmıyordu.
- Ayırınca (25 dk'lık doğrulama, A1 + A2 birlikte, tabloya yazarken): **20 atağın 20'si en çok 3,56 saniyede**, yanlış alarm 0;
  susan sensör 5/5, yanlış alarm 0. Tablo yazması 30 saniyeye sığdı (en çok 20 s).
- **Bedeli:** Pano en çok ~50 saniye geriden gelir. Bir de küçük dosya birikiyor (25 dk'da 699 dosya) → uzun koşuda `OPTIMIZE` gerekir.
- **Bellek:** A1 + A2 birlikte Spark'ta en çok 4,33 GiB; bütün sistem 6,6 GiB'in 5,6'sı.

**Dürüst not (A2):** Doğrulamada bir susma **6,3 saniyede** yakalandı (B4'te en çok 5,1 görmüştüm). Nedenini ayırdım: yeni tasarım değil,
2 saniyelik yığının sınırı — susma yığının kötü anına denk gelince 2 saniyeye kadar bekliyor. Tasarımın tavanı ~7 s. B6'da daha kısa yığın /
daha düşük eşikle ölçeceğim (K-10b).

**Hoca sorarsa:** *"Pano neden canlı değil?"* → Uyarı canlı (≤ 3,6 s); pano yarım dakikada bir. Her 2 saniye yazmak uyarıyı 17 saniyeye çıkarıyordu.

## 17. Kitte yaptığımız iki değişiklik (K-01, K-02)
**Basit anlatım:** Hocanın verdiği hazır ortamda (kit) iki şeyi değiştirdik; ikisi de deneylerin doğru ölçmesi için.

**K-01 · Kafka verisini kalıcı yapmak (hocanın 24 Kas güncellemesi):** Eskiden Kafka mesajlarını Docker'ın kalıcı diskine yazmıyordu;
konteyner yeniden yaratılınca bütün mesajlar gidiyordu. Güncellemeyi aldık. *Neden:* yeniden başlatma (B7) ve Kafka kesintisi (B8) deneyleri
"Kafka yeniden açılınca veri duruyor mu?" sorusuna dayanıyor; veri kalıcı değilse deney Kafka'yı değil kit hatasını ölçer.
B8'de doğrulandı: k17b/e/f'de Kafka kapanıp açıldıktan sonra konu okunduğunda kesintiden önce yazılan mesajların hepsi oradaydı (üretici ↔ Kafka kayıp 0).
- *S: Kafka diski giderse?* → Tek düğüm, tek kopya → veri gider. Üretimde 3 kopya (replika 3, min.insync 2).

**K-02 · S3 sağlık kontrolü (C'nin bulduğu):** S3 konteyneri hep "hasta" görünüyordu, diğerleri başlamıyordu. Kök neden: kontrol `localhost`'a
gidiyordu; `localhost` önce IPv6 adresine (::1) çözülüyor ama SeaweedFS yalnız IPv4'te dinliyor. Üç deneme: `localhost` → hata, `127.0.0.1` → çalıştı,
`s3` → çalıştı. C'nin çözümü (`s3`) korundu.
- *S: Kiti neden değiştirdiniz?* → Kontrol yanlış adrese gidiyordu; üç denemeyle kanıtladık.

## 18. Dört soru nasıl kapandı? (K-03) ve tablo sütunu (K-16)
**Basit anlatım:** Proje dört soru istiyor: iki toplu (A'nın T1, T2) ve iki akış (benim A1, A2).
- **A1 — "son 10 dk'da normal dışına çıkan sensör":** "Normal" tanımı A'nın eşik tablosundan (bölge × saat, 504 satır); toplu T2 de aynı tabloyu
  kullanıyor → "akıştaki anomali ile tablodaki anomali aynı mı?" sorusunun cevabı **evet, aynı tablo**. Kural: 1 dk'lık kayan pencerede sıçrama
  oranı > %1 ve en az 15 sıçrama (K-09). Sonuç: 40/40 arıza en çok 3,67 s'de, 0 yanlış alarm.
- **A2 — "susan sensör":** olmayan veriyi bulmak için sensör listesiyle yoklama; 3 s sessizlik = susma (K-10, K-10b): 4,2–4,4 s, 0 yanlış alarm.
- *Neden A1 ve A2 aynı şey değil?* A1 gelen veriye bakar, A2 gelmeyen veriye.
- *A'nın önerisi (her sensöre kendi eşiği) neden seçilmedi?* Gürültülü sensör kendi gürültüsüne göre "normal" sayılır, sensörler arası fark
  kaybolur; T2'nin "hangi model daha çok anomali üretiyor" sorusu anlamsızlaşır.

**K-16 · Tabloya `bolge` sütunu:** C'nin panosu bölgeye göre süzüyor; tablomuzda bölge yoktu → süzgeç boş dönerdi. A1 eşiği zaten bölgeye bağlı
olduğu için iş her ölçümün bölgesini biliyor, eklemek bedava. `model` eklenmedi: kararda kullanılmıyor, servis katmanı (C) ekliyor — aynı bilgi
iki yerde tutulmasın. Gerekçe (Eren, 28 Kas): *"A1 eşiği zaten bölge × saat bazında olduğu için akış işi her ölçümün bölgesini biliyor, yani `bolge` bizim için bedava ve tabloyu kendi başına okunur kılıyor. Model ise kararda kullanılmayan bir boyut bilgisi; onu servis katmanının eklemesi doğru, yoksa aynı bilgiyi iki yerde tutmuş oluruz."*

## 19. A1 ve A2 neden iki ayrı Spark işi? (K-11d)
**Basit anlatım:** İki işi iki ayrı programda çalıştırıyorum. Biri çökerse diğeri çalışmaya devam ediyor.
- **Ölçüm (`kanit/b5/dog1-bellek.csv`):** ikisi birlikte en çok 4,33 GiB; bütün kit 5,61 / 6,62 GiB → ~1 GiB pay.
- **Alternatif:** tek programda dört sorgu → ~1 GiB az bellek, ama bir sorgunun hatası hepsini durdurur.
- **Kanıt ki faydalı:** B7'de ikisini ayrı ayrı öldürüp başlattım; B8'de Kafka kesintisinde ikisi bağımsız düşüp kendini yeniden başlattı.
- **Gerekçe (Eren, 4 Ara):** *"A1 ile A2'yi iki ayrı Spark işi olarak çalıştırdım. Birlikte en çok 4,3 GiB tuttular, kitin 6,6 GiB'ına sığdılar. Ayrı olmalarının faydası şu: biri çökerse ya da yeniden başlatılırsa diğeri etkilenmiyor. Bedeli bir JVM'lik, yaklaşık 1 GiB fazla bellek."*
- *S: Bellek yetmezse?* → İlk sınır bu olur; tepe yük deneyinde (B8, K-19) ölçülüyor.
