# Rol B Rapor Taslağı — Bölüm 8: Akış Hattı (Z8)

> Hazırlayan: Eren (Rol B) · Şablon 3 IoT · Kararların tamamı, alternatifleri ve gerekçeleri `notlar/B/B-karar-defteri.md`'de (K-xx numaraları);
> bu bölümdeki her sayı `kanit/olcum/B.csv`'de satır olarak ve parantez içinde verilen kanıt dosyasında. Ölçülmeyen değerler "(hesap)",
> "(belgeden)", "(benzetim)" ya da "(öneri)" diye etiketlidir. Makine: i5-13500H, 13,7 GB RAM, Docker'a 16 CPU / 6,6 GiB.

## 8.1 Senaryo kartı ve ana gerilim

| Hız | Tepe | Uyarı | Geç veri | Kayıp sınırı |
|---|---|---|---|---|
| 2.000 ölçüm/s | ×2 = 4.000/s | **5 s** | olayların %15'i en çok **2 dk** geç | ≤ %0,1 |

Az ölçüm kaybetmek için geç gelen ölçümü 2 dakika beklemek gerekir; uyarı ise 5 saniyede çıkmalıdır. Çözümümüz bu iki işi **iki ayrı ana**
ayırmaktır: uyarı, pencerenin kapanmasını beklemeden her 2 saniyelik yığında güncellenen sayımdan çıkar (`update` kipi). Kesin sayı ise
watermark geçince oluşur. Böylece uzun watermark yalnız belleği büyütür, uyarıyı geciktirmez (§8.7).

**Hat:** `uretici.py` → Kafka konusu `sensorler` (3 bölüm, anahtar `sensor_id`) → iki Spark Structured Streaming işi:
- **A1** "son 10 dk'da normal dışı sensör" (`is/akis/a1_anomali.py`),
- **A2** "susan sensör" (`is/akis/a2_susan.py`).

Her iş iki yola ayrılır:
- **hızlı yol:** her 2 s'de (A2'de 1 s) konsola uyarı;
- **kayıt yolu:** her 30 s'de Delta tablosuna MERGE (`s3a://tablolar/akis_iot_a1`, `akis_iot_a2`).

Checkpoint'ler `s3a://islenmis/_checkpoint/iot/` altındadır.

## 8.2 Konu tasarımı: bölüm sayısı, anahtar, sıralama (K-05, K-06)

**Bölüm sayısı = 3.** 20.000 olaylık yığın (tepe × 5 s) farklı bölüm sayılarıyla işlendi:

| Bölüm | 1 | **3** | 6 | 12 |
|---|---|---|---|---|
| Ortalama işleme (ms) | 617 | **507** | 516 | 508 |
| Denge, `sensor_id` (en dolu ÷ ortalama) | – | **1,064** | 1,399 | 1,450 |

- Hepsi 5.000 ms sınırının çok altında; 3'ten sonra hız kazancı yok.
- Bölüm arttıkça denge bozuluyor, çünkü 200 anahtar az.
- 3 bölüm, ileride üç okuyucuya (makineye) bölmeye izin veriyor. Bölüm sayısı sonradan azaltılamaz; artırılırsa anahtar→bölüm eşlemesi değişir.
- 3 bölümde 20.000 olay 507 ms'de işlendi (hesap: ≈ 39.000 olay/s, tepenin ~10 katı). Yük bunun ötesine çıkarsa bölüm artırımı ve çok makine gerekir.

**Anahtar = `sensor_id`.** Aynı anahtar aynı bölüme düşer ve o bölümde yazılma sırasıyla durur. 3 bölümde denge:

| Anahtar | Denge (en dolu ÷ ortalama) |
|---|---|
| **`sensor_id`** | **1,064** |
| anahtarsız | 1,007 |
| `bolge` | 1,700 (bir bölüm diğerinin ~4 katı) |

Anahtarsız yazım en dengelisidir, ama sensör başına sıra kalmaz. `sensor_id` neredeyse aynı dengeyi sıra garantisiyle veriyor.

**Sıralama nerede geçerli?**
- Yalnızca bir bölümün içinde ve **yazılma** sırası olarak. Konunun tamamında sıra yoktur.
- Olay zamanı sırası da değildir: B1'de 144 mesaj olay saatinde geri gitti.
- Dürüst sınır: A1 ve A2 sensöre göre gruplarken veriyi yeniden dağıtıp olay saatine göre işler; bu yüzden sonuçları anahtar seçimine bağlı değildir.

Anahtarın getirisi şunlardır:
- Kafka'yı doğrudan okuyan başka tüketiciler için sensör başına sıra.
- Aynı sensörün tekrar kopyalarının aynı bölüme düşmesi (§8.6).
- İleride "her sensörün son durumu" için log compaction imkânı.

**Bulgu (doğrulandı, `kanit/b8/bolumleyici-dogrulama.txt`):** Aynı anahtar Python üreticisinde ve Java istemcisinde farklı bölüme düşebiliyor
(denge 1,105 ↔ 1,064). Python üreticisinin yazdığı 201 anahtarın:
- 201'i librdkafka'nın `crc32 % 3` formülüyle uyuşuyor;
- yalnız 59'u Java'nın `murmur2 % 3` formülüyle uyuşuyor.

Sonuç: aynı konuya iki farklı istemciyle yazılırsa anahtar başına sıra garantisi bozulur. Tek üretici kullandığımız için bizde bu risk yok.

**Çoğaltma:** Kitte tek Kafka düğümü olduğu için replika 1. Üretimde replika 3 ve `min.insync.replicas=2` olmalıdır (öneri; kitte ölçülemez).

## 8.3 Üretici ayarları: `acks=all` + idempotent (K-07)

| Ayar | Ne sağlar | Bedel |
|---|---|---|
| `acks=all` | Mesaj, eşzamanlı bütün kopyalar yazınca onaylanır → düğüm çökmesinde kayıp yok | Her mesajda en yavaş kopya beklenir |
| idempotent | Ağ hatasında yeniden gönderilen mesaj ikinci kez yazılmaz (üretici kimliği + sıra numarası) | Küçük üst bilgi |

**Ölçüm (B2):** Dört ayar kombinasyonunun hızı 47.839–48.623 olay/s; fark %1,6'nın altında. Kitte fark çıkmamasının üç nedeni var:
1. Replika 1 olduğu için `all` = `1`.
2. Darboğaz Kafka değil, Python üreticisi.
3. Ağ hatası olmadığı için yeniden deneme yok.

**Faydası B8'de ölçüldü (`kanit/b8/kesinti-k17*.txt`):** Kafka 20 s durdurulup başlatıldı.
- `acks=0` ile 1 ölçüm sessizce kayboldu (583.945 üretildi → 583.944 Kafka'da; tek koşu).
- `acks=all` ile üç koşuda kayıp 0.

**Sınır:** `acks` yalnız Kafka'ya gönderilmiş mesajı korur, üreticinin yerel kuyruğundakini korumaz. Kafka 90 s kapalı kalınca kitin üreticisi
kuyruk dolduğu için çöktü ve 100.000 mesaj kayboldu (Bölüm 11, K-17).

**Idempotent üretici tekrarı neden önlemiyor?** Verideki tekrarlar (~%0,2) ağ kaynaklı değil, uygulama düzeyinde: aynı olay iki ayrı `send` ile
gönderiliyor. Kafka bunları iki ayrı mesaj görür; ayıklama Spark'ta yapılır (§8.6).

## 8.4 A1 — "son 10 dakikada normal dışı sensör" (K-08, K-09a–e)

**Normal dışı ölçüm (K-09a, A ile ortak; T2 aynı tabloyu kullanır):** Ölçüm, kendi bölgesinin o saatteki medyanından **5 × dirençli ss**'den
fazla saparsa anomalidir (dirençli ss = 1,4826 × MAD).
- Eşik tablosu 7 bölge × 24 saat × 3 ölçü = 504 satırdır.
- A'nın Spark tablosu B'nin bağımsız DuckDB hesabıyla 504/504 satırda aynı çıktı (fark 0,0).
- 3σ kuralı nemde sıçrama yokken ölçümlerin %0,25'ini işaretliyordu (k = 4'te %0,005). Bölge×saat tabanında k = 4/5/6 için oran %0,40'ta sabit kaldı (plato).

**Normal dışı sensör (K-09b–e):** Tek sıçrama sensörü normal dışı yapmaz.
- Toplu veride 190 sağlam sensörün sıçrama oranı %0,2–0,4; bu bağımsız ölçüm hatası.
- Arızalı 10 sensörde oran %2,0–2,7 ve sıçramalar kümeli.

Kural, ölçümle üç adımda bulundu:

| Adım | Kural | Sonuç (kanıt) |
|---|---|---|
| K-09c | 10 dk sabit pencere, oran > %1 ve ≥ 12 sıçrama | 600 sensör-pencerede yanlış alarm 0; sağlam sensörün oran > %1 iken en çok 8 sıçraması (`kanit/b3/oran-analiz.txt`) |
| K-09d `enj1` | aynı kural, 40 arıza atağı enjekte (pencerenin 5./300./570./595. s'sinde) | 40/40 yakalandı, medyan 4,44 s, **en çok 6,34 s**, 5 s içinde 27/40, yanlış alarm 1 |
| K-09e | 7 kural aynı 5.713.756 mesajla çevrimdışı karşılaştırıldı → **1 dk kayan pencere (10 s adım), oran > %1 ve ≥ 15 sıçrama** | canlı `enj2`: **40/40, medyan 2,81 s, en çok 3,67 s, 40/40 ≤ 5 s, yanlış alarm 0** |

**Neden kayan pencere?** 10 dakikalık sabit pencerede oranın paydası pencere boyunca 0'dan ~5.700'e büyüyor (tam pencerede sensör başına ortalama 5.698 ölçüm). Bu iki sorun çıkarıyordu:
- Pencere sonunda başlayan atak oranı geç yükseltiyordu: 6,34 s, kart aşıldı.
- Pencere başında birkaç sıçrama oranı şişiriyordu: 1 yanlış alarm.

1 dk'lık kayan pencere ikisini de çözdü.

**Neden 15 sıçrama?** Sağlam 190 sensörün herhangi bir 60 saniyedeki en çok sıçraması 10; atakta dakikada ~600 sıçrama var
(`kanit/b3/k09e-marj.txt`). 15, sağlamın 5 üstündedir ve 12'ye göre tespite yalnız 0,3 s ekler.

"Son 10 dakika" sorusu raporlamada korunur: `akis_iot_a1` satırı 10 dk rapor penceresi başınadır ve o 10 dakikada kural en az bir kez tetiklendiyse
`esik_asildi` = 1 olur.

**Arıza enjeksiyonu neden?** Toplu veride gerçek arıza günde bir kez geliyor. Enjeksiyonun dayanağı şöyle:
- Atağın şekli veriden ölçüldü: sıçrama payı medyan %50,5, gerçek sapma büyüklükleri.
- Kafka'dan geri okunan enjeksiyon payı %51,5–53,9.
- Sınırı: atak sırasında o 10 sensörün mesaj hızı ikiye çıkıyor; oran ve sapma gerçek, hız değil.

**Trigger = 2 s (K-08):** En kötü uyarı gecikmesi şöyle ölçüldü:

| Trigger | En kötü gecikme |
|---|---|
| 1 s | 1,77 s |
| **2 s** | **2,43 s** |
| 5 s | 5,65 s (26 yığının 18'i 5 s'yi aştı) |

Kitin varsayılanı olan 10 s kartı ihlal eder.

## 8.5 A2 — susan sensör (K-10, K-10b)

A2 **gelmeyen** veriyi arar. Spark gelmeyen anahtar için satır üretmez. Bu yüzden her yığında sensör listesi (`sensorler.csv`) ile bir
"son görülme" tablosu karşılaştırılır (`foreachBatch`).

İki tasarım kararı ölçümle zorunlu oldu:
1. **Son görülme = sensörün en büyük olay saati** (varış saati değil). Sensör sustuktan sonra eski ölçümleri ~2 dk boyunca geç gelmeye devam
   ediyor; varış saatine bakan kural susmayı 98–118 s geç gördü (B4).
2. **"Şimdi" = bütün sensörlerdeki en yeni olay saati** (duvar saati değil). Hat takılırsa "şimdi" de durur ve 200 sensöre birden yanlış alarm çıkmaz.
   Bu tasarım Kafka kesintisinde sınandı: altı koşuda kesinti kaynaklı sensör alarmı 0 (K-17).

**Yöntem yarışı (`kanit/b4/a2-sonuc-yaris1.txt`; 30 dk, 3,5 M mesaj, iki yöntem aynı işte aynı veride):**

| | **Tablo + sensör listesi (seçilen)** | Spark durumlu zaman aşımı (`applyInPandasWithState`) |
|---|---|---|
| Yakalanan | **7/7** | 5/7 |
| Yanlış alarm | 0 | 0 |
| Gecikme (son ölçüm → alarm) | **4,6 / 5,0 / 5,1 s** | 7,3 / 7,9 / 8,2 s |
| Kaçırdığı | — | baştan susan sensor-057 ve hiç göndermeyen sensor-001 |

Pencerede sayım yöntemi ölçülmeden elendi: gelmeyen sensör için satır hiç oluşmaz.

**Eşik ve yoklama aralığı (K-10b):**
- Doğrulama koşusunda (`dog1`) bir susma 6,3 s'de yakalandı.
- Gecikme üç parçaya ayrıldı: eşik + bir sonraki yoklamaya kadar bekleme (0…T) + işleme (B4–B7 koşularında 25 susmada 0,34–1,22 s). Eski ayarın (eşik 4 s, yoklama 2 s) tavanı ~7 s'ydi.
- Sağlam sensörde görülen en uzun sessizlik **2,15 s** (220 senaryoluk benzetim, `kanit/b6/k10b-benzetim.txt`).

| Eşik / yoklama | Koşu ortası susma (en az / medyan / en çok) | Yanlış alarm | A1'in 2 s'yi aşan yığını |
|---|---|---|---|
| 4 s / 2 s (`dog1`) | 4,5 / 5,0 / 6,3 s | 0 | %0,3 |
| **3 s / 1 s (`k10b1`, seçilen)** | **4,2 / 4,3 / 4,4 s** | 0 | %9 |
| 3 s / 0,5 s (`k10b2`) | 3,1 / 3,4 / 3,5 s | 0 | %19 |

Yarım saniyelik yoklama bir saniye daha kazandırıyor, ama aynı makinedeki A1'in yavaşlayan yığınlarını iki katına çıkarıyor. 3 s / 1 s kartı tutuyor.

**Sınırlar:**
- Koşu başında zaten susan sensörler, işin açılışından 5,4 s sonra bulunur (tek seferlik).
- Eşik üretim hızına bağlıdır: daha yavaş hızda sağlam sessizlik uzar.

## 8.6 Yazma biçimi ve tekrar ayıklama (K-11a, K-12)

**Hızlı yol / kayıt yolu (K-11a, `kanit/b5/k11a-sonuc.txt`).** İlk tasarım her 2 saniyelik yığında Delta tablosuna da yazıyordu:

| | Yazmasız | Append her yığında | MERGE her yığında |
|---|---|---|---|
| Yığın süresi medyan / en çok | **1,2 / 3,5 s** | 16,0 / 19,7 s | 17,3 / 18,3 s |
| 2 s'yi aşan yığın | %2 | %100 | %100 |

Akış dışında tek başına 200 satırlık bir MERGE bile 1,0–1,3 s sürüyor. Bu yüzden uyarı her 2 s'de konsola, tablo 30 s'de bir MERGE ile yazılıyor.

Doğrulama koşusunda (`dog1`, 25 dk, A1 + A2 birlikte, tablolara yazarken):
- A1: 20/20 atak en çok 3,56 s'de, yanlış alarm 0.
- A2: 5/5 susma, yanlış alarm 0.

Bedeli: pano en çok ~50 s geriden gelir. Uyarı gecikmez.

**Tekrar ayıklama (K-12, `kanit/b5/k12-sonuc-k11a-merge.txt`; 1.172.170 mesaj).** Mesajda olay kimliği yok. Üç anahtar karşılaştırıldı:

| Anahtar | Atılan | Sonuç |
|---|---|---|
| ham mesaj (değer baytları) | 2.351 (%0,201) | kalan 1.169.819 = üreticinin "gönderildi" sayısı, birebir |
| ayrıştırılmış bütün alanlar | 2.351 | aynı |
| (sensor_id, olay_zamani) | 130.497 (%11,1) | **128.146 gerçek ölçümü yanlışlıkla atar** |

Seçilen anahtar: ham mesajın 8 baytlık özeti (`xxhash64`) + olay saati (`dropDuplicates` + watermark).
- Tekrar çiftlerinin hepsi aynı bölümde, ardışık ofsette ve en çok 1 ms arayla. Bu yüzden durumu watermark süresi kadar tutmak yetiyor.
- A1 sonucuna etkisi küçük: ayıklanmasa sıçrama 3.459, ayıklanınca 3.454 (oran farkı 0,0002 puan). Ama ölçüm sayıları ayıklanmazsa %0,2 şişik kalır.
- A2'de ayıklama yok: A2 sensör başına en büyük olay saatini tutar, tekrar bunu değiştirmez.

## 8.7 Pencere + watermark (K-13)

Watermark = görülen en yeni olay saati − W. Bunun gerisinde kalan ölçüm atılır.
- Kısa W kayıp demektir.
- Uzun W daha çok durum belleği demektir.
- A1 `update` kipinde çalıştığı için W uyarıyı geciktirmez.

**Deney (`is/olcum/b6_k13_deneyi.sh`).** Üretici 15 dk boyunca 2.000 msg/s yazdı; kayıt her W için A1'e **yeniden oynatıldı**. Yığın boyu
canlıdaki gibiydi ve herkes birebir aynı veriyi gördü; fark yalnız W'den geliyor. Kayıp iki yoldan ölçüldü:
- uyarı yolu: Spark'ın `numRowsDroppedByWatermark` sayacı;
- tablo yolu: Σ ölçüm, W = 60 dk referansıyla karşılaştırıldı.

**Geç oranı 0,3 (kartın iki katı, zor durum; `kanit/b6/k13-sonuc-k13a.txt`).** Kafka dökümünde 1.754.528 ölçümün %29,99'u geç; gecikme 30,0 …
120,0 s (medyan 75 s).

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 30 s | %29,31 | %14,08 | 11 / 25 MB |
| 1 dk | %19,63 | %4,80 | 20 / 38 MB |
| 90 s | %9,72 | %0,034 | 32 / 60 MB |
| 2 dk | **%0,265** (4.646 ölçüm) | %0 | 51 / 73 MB |
| **2,5 dk** | **%0** | **%0** | **60 / 74 MB** |
| 3 dk | %0 | %0 | 71 / 125 MB |

**Kart oranı 0,15 (`kanit/b6/k13-sonuc-k13b.txt`).** 1.757.369 ölçümün %14,97'si geç; gecikme 30,0 … 120,0 s (medyan 75 s).

| W | Uyarı yolu kayıp | Tablo yolu kayıp | Durum belleği (uyarı / tablo) |
|---|---|---|---|
| 90 s | %4,64 (81.539 ölçüm) | %0,001 (18) | 37 / 70 MB |
| 2 dk | **%0,003** (57 ölçüm) | %0 | 57 / 78 MB |
| **2,5 dk** | **%0** | **%0** | **65 / 81 MB** |

**İki oranın karşılaştırması (kaçırılan ölçüm):**

| W | Geç oranı 0,3 | Geç oranı 0,15 (kart) |
|---|---|---|
| 2 dk | 4.646 (%0,265) — kart sınırını aşar | 57 (%0,003) — sınırın altında |
| 2,5 dk | 0 | 0 |

Gözlemler:
- Uyarı yolu basit modele uyuyor: kayıp ≈ P(gecikme > W).
- Tablo yolu daha az kaybediyor, çünkü 30 s'de bir çalıştığı için geç ölçüm fiilen ~W + 30 s bekleyebiliyor.
- 2 dk, ölçülen en büyük gecikmenin tam kendisi; payı sıfır olduğu için sınırdaki ölçümler atılıyor. Kart oranında bu kayıp sınırın altında
  kalıyor, iki kat geç veride aşıyor.
- Tablo kaybı Spark'ın kendi sayacıyla tutuyor (593 ↔ 593).

**Seçim: W = 2,5 dk** — kartın 2 dk'sı artı 30 s pay. İki geç-veri oranında ve iki yolda da kayıp 0. Bedeli 2 dk'ya göre birkaç on MB durum belleği; yığın süreleri değişmedi.
3 dk kayıpta ek kazanç getirmedi ama tablo yolunda belleği 74 → 125 MB yaptı.

**Varsayım:** Gerçek gecikmeler kartı 30 s'den fazla aşarsa kayıp yeniden başlar.

## 8.8 Teslim garantisi ve yeniden başlatma (K-14)

Spark + Kafka **en az bir kez** verir. Bir yığın işlendikten sonra, checkpoint'e "bitti" yazılmadan önce çökülürse o yığın yeniden gelir.
Çift sayımı yazmanın kendisi önlemelidir.

**Deney (`is/olcum/b7_k14_deneyi.sh`).**
- Sabit bir kayıt (927.438 mesaj) her koşuda yeniden oynatıldı.
- A1 her koşuda üç kez `kill -9` ile öldürüldü:
  - rastgele bir anda;
  - tablo yazması sürerken;
  - yazma bittikten sonra, checkpoint işlenmeden önce (en kötü an).
- Tablo, hiç kesilmeyen koşuyla satır satır karşılaştırıldı (`kanit/b7/k14-sonuc-k14a.txt`).

| Koşu (3 × kill -9) | Kayıp satır | Çift satır | Σ ölçüm |
|---|---|---|---|
| kontrol ↔ kaynak (Kafka) | — | — | 925.222 = 925.222 |
| **MERGE (gerçek sink)** | **0** | **0** | birebir |
| append + `txnAppId/txnVersion` | 0 | 0 | birebir |
| append korumasız (karşıt deney) | 0 | **200** | **+179.577 (%19,4)** |

- MERGE çift saymıyor, çünkü sayım sorgusu her yığında pencerenin o ana kadarki **tam** sayısını verir ve MERGE onu toplamaz, **yerine koyar**.
- Öldürmelerden ikisi tablo yazmasının ortasına denk geldi; Delta commit'i atomik olduğu için yarım yazma tabloda görünmedi.
- Tekrar koşusunda (`k14c`, 457.238 ölçüm) yine kayıp 0, çift 0.

**Garanti:**

| Çıktı | Garanti | Neden / ölçüm |
|---|---|---|
| Delta tablosu | **etkide tam bir kez** | Yazma idempotent, Delta commit'i atomik |
| Konsol uyarısı | **en az bir kez** | `k14a`'da 20 tekil atak → yeniden başlatmalarla 40–50 uyarı; kayıp 0 |

A1 artık açılışta "uyarılan sensörler" listesini tablodan geri okuyor. Uyarı tabloya yazıldıktan sonraki çökmelerde tekrar sıfıra indi (`k14c`: 20 atak → 20 uyarı).
Kalan sınır: çökme uyarıdan sonraki ~30 s içinde (ilk tablo yazmasından önce) gelirse uyarı yine tekrar edebilir.

**Yeniden başlatmada ne oldu?**
- A1 ilk tablo yazmasına 28,9–47,1 s'de döndü (Spark açılışı + ilk yığın).
- A2 (`kanit/b7/a2-sonuc-k14b.txt`): kesinti 47 s sürdü. Tablodan geri okunan "son görülme" öldürme anından 17,6 s gerideydi (tavan 30 s).
- Biriken veri tek yığında işlendi; yanlış alarm 0.
- Susmakta olan sensör için ikinci alarm çıkmadı.

Ölçülmeyen sınır: kesinti içinde başlayıp yine kesinti içinde biten bir susma görülmez.

B8'de sorgular Kafka kesintisinde de düştü. Artık aynı checkpoint'ten kendiliğinden yeniden başlıyorlar ve 90 s kesintide kayıp yine 0
(Bölüm 11, K-17).

## 8.9 Bölümün özeti

| Kart şartı | Sonuç | Kanıt |
|---|---|---|
| Uyarı ≤ 5 s (A1) | 40/40 atak, en çok 3,67 s; tablo yazarken 20/20 ≤ 3,56 s | `kanit/b3/enjeksiyon-sonuc-enj2.txt`, `kanit/b5/a1-sonuc-dog1.txt` |
| Uyarı ≤ 5 s (A2) | koşu ortası susma 4,2–4,4 s | `kanit/b6/a2-sonuc-k10b1.txt` |
| Kayıp ≤ %0,1 (geç veri) | W = 2,5 dk'da %0 (geç oranı 0,3 ve 0,15) | `kanit/b6/k13-sonuc-k13a.txt`, `k13-sonuc-k13b.txt` |
| Kayıp/çift (çökme) | 3 × kill -9: kayıp 0, çift 0 | `kanit/b7/k14-sonuc-k14a.txt` |
| Tepe yük | ölçülen 3.695/s'de (kartın 1,85 katı) A1 20/20 ≤ 4,30 s, A2 ≤ 4,3 s (K-19 düzeltmesiyle; öncesi 10/20, 5,74 s). 5.575/s'de A1'in 1 GB heap'i doldu (Bölüm 11) | `kanit/b8/tepe-ozet.txt` |

**Sınırlılıklar:**
- Tek düğüm Kafka (replika 1).
- Arıza atakları enjeksiyonla doğrulandı; atağın şekli veriden ölçüldü, zamanlaması bizim.
- A1 yalnız sıçramaları yakalar; yavaş kayan (drift) sensör ayrı yöntem ister.
- Eşik tablosu geçmişten hesaplandığı için mevsimle yeniden hesaplanmalı.
- Konsol uyarısı en az bir kez garantilidir.
