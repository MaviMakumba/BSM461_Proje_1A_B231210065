# Bölüm 4 — Servis Deposu, REST API ve Canlı İzleme Panosu (Üye C)

## 4.1 Servis Deposu Tasarımı ve Gecikme Ölçümü (Z6)
Son kullanıcı sorgularının doğrudan S3 üzerindeki ham/Parquet dosyalarını taramasını önlemek amacıyla ön-hesaplanmış özetler **MongoDB 7.0** (`bsm461` veritabanı) üzerine aktarılmış ve bileşik indeksler tanımlanmıştır (`servis/z6_mongo_yukle_olcum.py`; yükleme + indeksleme `1,83 sn`, `kanit/c_z6_servis_gecikme.txt`):
- `sensor_ozet` (`200` belge): `sensor_id (unique)`, `(bolge, anomali_sayisi DESC)`
- `bolge_saat_ozet` (`168` belge = 7 bölge × 24 saat): `(bolge, saat)` (unique)
- `akis_a1_anomali` ve `akis_a2_susan`: `(esik_asildi, pencere_bit DESC)`

`N = 1.000` karışık okuma sorgusu altında ölçülen gecikme değerleri:
- **p50 (ortanca):** `0,28 ms` · **p95:** `0,41 ms` · **p99:** **`0,47 ms`** · **En yüksek:** `1,84 ms`
- Senaryo kartındaki **`≤ 2.000 ms`** hedefi `4.255×` güvenlik payıyla karşılanmıştır (hesap: 2.000 / 0,47).

## 4.2 Erişim deseni, veri modeli ve seçim gerekçesi (Z6)
**Hangi sorgu, ne sıklıkla?** Panonun sorduğu sorular `servis/pano_api.py`'deki uç noktalardır (koddan):

| Uç nokta | Sorgu | İndeks | Sıklık |
| :--- | :--- | :--- | :--- |
| `/api/ozet?bolge=…` | bir bölgenin sensörleri, anomali sayısına göre sıralı, ilk 10 | `(bolge, anomali_sayisi DESC)` | pano açıkken 10 sn'de bir |
| `/api/sensor/<id>` | tek sensörün özeti | `sensor_id` (unique) | kullanıcı tıkladıkça |
| `/api/anomaliler`, `/api/susan` | eşiği aşan son pencereler | `(esik_asildi, pencere_bit DESC)` | 10 sn'de bir |

Erişim deseni **anahtarla nokta okuma + küçük bir filtreli sıralama**dır; tarama ya da tam metin araması yoktur. Gecikme sınırı p99 ≤ 2.000 ms.

**Veri modeli: gömme.** `sensor_ozet` belgesi sensörün `bolge`, `model`, `kurulum_yili` bilgisini kendi içinde taşır; boyut tablosuyla birleştirme yükleme sırasında bir kez yapılır, pano sorgusu birleştirme yapmaz. Referans (ayrı `sensorler` koleksiyonu) seçilseydi her pano isteği iki okuma olurdu. Bedeli: bir sensörün modeli değişirse özet yeniden yüklenmeli; yükleme zaten koleksiyonu baştan yazıyor (1,83 sn).

**Alternatifler:**
- *Panoyu doğrudan S3'teki Parquet'ten DuckDB ile beslemek:* temiz katmanın tam taraması 0,22 sn sürdü (`kanit/c_z10_temizleme_ozeti.txt`), yani bugün sınırın altında. Ama her 10 sn'de bir tam tarama demek; süre veriyle büyür (30 günde 14 günün ~2 katı, hesap) ve her istek S3'teki bütün dosyaları yeniden okur. Özet koleksiyonundaki nokta okuma veri büyüdükçe değişmez. Canlı akış tablolarını (`akis_iot_a1/_a2`) bu yolla okuyoruz, çünkü onlar küçüktür (aşağıda).
- *Redis:* anahtarla okumada uygun ama "bölgeye göre filtrele + anomaliye göre sırala" için ikincil indeks yok; sıralı kümeleri elle kurmak gerekir. (yorum; ölçülmedi)
- *PostgreSQL:* bu desen için o da yeterdi; MongoDB'yi belge modeli (gömme) ve kitte hazır olduğu için seçtik. (yorum; ölçülmedi)

**Shard / bölüm anahtarı riski.** Kitte tek `mongod` var, parçalama yok. Sensör sayısı büyüyüp parçalamak gerekirse:
- `bolge` anahtarı **kötü** olur: yalnız 7 değer var (az kardinalite), en çok 7 parçaya bölünebilir ve kalabalık bölge sıcak nokta olur.
- `sensor_id` (hashed) **dengelidir**, ama "bir bölgenin sensörleri" sorgusu bütün parçalara gider (scatter-gather).
- Öneri: `{bolge: 1, sensor_id: 1}` bileşik anahtar; bölge sorgusu hedefli kalır, bir bölge içinde sensörlere bölünür. (öneri; ölçülmedi)

## 4.3 Canlı İzleme Panosu ve Akış Entegrasyonu (Z9)
- **Ne gösteriyor?** Toplam sensör/ölçüm/uç değer kartları, servis p99'u, bölgeye göre en riskli 10 sensör, A1'in eşiği aşan pencereleri ve A2'nin susan sensörleri (Şekil 9.1).
- **Verisini nereden alıyor?** Toplu özetler MongoDB'den; akış sonuçları B'nin Delta tabloları `s3://tablolar/akis_iot_a1` ve `akis_iot_a2`'den DuckDB **`delta_scan`** ile (`ORDER BY pencere_bit DESC LIMIT 500`) okunup Mongo'ya aktarılır.
- **Ne sıklıkla güncelleniyor?** Tarayıcı her **10 sn**'de API'yi yeniden çağırır (`setInterval(yukle, 10000)`); akış tabloları ise **30 sn**'de bir yazılır (bölüm 8). Bu yüzden pano uyarıyı en çok ~30–50 sn geriden gösterir; uyarının kendisi konsolda 5 sn içinde çıkar.
- **Neden Kibana değil?** Kibana yalnız Elasticsearch'teki veriyi gösterir; sonuçlarımızı ayrıca ES'e yazmak gerekirdi. Python + DuckDB, Delta tablolarını kopyalamadan okuyor.
