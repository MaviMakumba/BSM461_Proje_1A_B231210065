# BSM 461 Dönem Projesi — Başlangıç Kiti

**Grup B231210065, Şube 1A, Şablon 3 IoT:** [Proje hattını sıfırdan çalıştırma](#sıfırdan-çalıştırma--grup-b231210065--şablon-3-iot) · [Rol A deneyleri](#toplu-hat-ve-depolama-deneyleri--rol-a) · [Rapor ve teslim](#rapor-kapağı-ve-teslim)

Bu kit, dönem projesinde kullanacağınız bütün altyapıyı **tek komutla** bilgisayarınızda ayağa kaldırır:
olay günlüğü (Kafka), nesne deposu (S3), toplu ve akış işleme (Spark), arama (Elasticsearch), pano (Kibana)
ve servis deposu örneği (MongoDB).
Ayrıca dört proje şablonu için **sahte veri üreten** bir üretici ve **doldurmanız gereken iskelet işler** içerir.

> ⚠️ **Kit projenin iskeleti değil, zeminidir.** "Ortam kurulamadı" mazeretini ortadan kaldırmak için verilir.
> Mimari kararlar, bileşen seçimi, bölümleme, garanti tasarımı ve analiz **sizindir** ve notlanan da odur.

---

## 1. Gereksinimler

| | En az | Önerilen |
|---|---|---|
| Bellek (RAM) | 8 GB (yalnızca çekirdek kit) | 16 GB |
| Docker'a ayrılan bellek | **5 GB** (çekirdek kit) | **7 GB** (Elasticsearch, Kibana ve MongoDB ile) |
| Boş disk | 10 GB | 20 GB |
| Yazılım | Docker Desktop (Windows / macOS) ya da Docker Engine + Compose (Linux) | — |
| İnternet | İlk kurulumda imajlar (~3 GB) ve Spark kütüphaneleri (~300 MB) indirilir | — |

**Docker'a ayrılan bellek** Docker Desktop → *Settings* → *Resources* → *Memory* bölümünden ayarlanır.
Windows'ta (WSL 2) bu ayar yoktur; WSL varsayılan olarak bilgisayar belleğinin yarısını kullanır — 8 GB'lık bir
bilgisayarda 4 GB yetmez. `%UserProfile%\.wslconfig` dosyasına şunu yazıp `wsl --shutdown` ile yeniden başlatın:

```ini
[wsl2]
memory=5GB
```

**Ölçülen bellek kullanımı** (aynı anda, tepe değer; Apple M4, 2026-10-05):

| Durum | Kafka | S3 | Spark | Elasticsearch | Kibana | MongoDB | **Toplam** |
|---|---|---|---|---|---|---|---|
| Çekirdek, boşta | 0,5 GB | 0,1 GB | — | | | | **0,7 GB** |
| Çekirdek, yük altında ¹ | 0,6 GB | 0,4 GB | 2,6 GB | | | | **3,5 GB** |
| Hepsi açık, boşta | 0,6 GB | 0,2 GB | — | 1,3 GB | 1,0 GB | 0,2 GB | **3,3 GB** |
| Hepsi açık, yük altında ² | 0,6 GB | 0,4 GB | 2,3 GB | 1,3 GB | 0,9 GB | 0,2 GB | **5,3 GB** |

¹ Üretici saniyede 500 olay + akış işi + aynı anda bir toplu iş. ² Buna ek olarak arama örneği 20.000 haber indeksliyor.

Docker'ın kendisi de yaklaşık 0,5 GB kullanır; önerilen değerler bu yüzden toplamın biraz üstündedir.
**En çok belleği Spark yer** — her `spark-submit` yaklaşık 1–1,3 GB'lık ayrı bir süreç açar. Belleğiniz azsa
aynı anda **tek** Spark işi çalıştırın ve kullanmadığınız Kibana'yı kapatın (`docker compose stop kibana`, 1 GB kazandırır).

**Windows:** Docker Desktop'ı **WSL 2** arka ucuyla kurun. Komutları **PowerShell** ya da **WSL terminali**nde
çalıştırın. `dogrula.sh` yalnızca WSL ya da Git Bash içinde çalışır; PowerShell'de 4. adımdaki
`docker compose exec araclar python araclar/dogrula.py` komutunu kullanın.

---

## 2. Kurulum — beş adım

```bash
# 1) Kit klasörüne girin
cd kit

# 2) Çekirdeği başlatın (ilk seferde imajlar indirilir: 5–15 dakika)
docker compose up -d

# 3) Kapsayıcıların durumuna bakın — kafka ve s3 "healthy" olmalı
docker compose ps

# 4) Doğrulayın (≈10 saniye)
./dogrula.sh

# 5) Spark tarafını da doğrulayın (ilk seferde kütüphaneler indirilir: 3–7 dakika)
./dogrula.sh --tam
```

Beklenen çıktı:

```
  ✅  Kafka  · yaz → oku                             yazılan mesaj geri okundu
  ✅  S3     · kovalar ve yaz → oku                  kovalar: ham, islenmis, tablolar · yaz/oku çalışıyor
  ✅  DuckDB · s3:// üzerinden Parquet               DuckDB s3:// üzerinden Parquet yazdı ve okudu (1 satır)
  ➖  Elasticsearch (yalnızca --profile arama ile)   kapalı — açmak için: docker compose --profile arama up -d
  ➖  MongoDB (yalnızca --profile servis ile)        kapalı — açmak için: docker compose --profile servis up -d

  🎉 Çekirdek kit çalışıyor.

✅ Spark → S3 Parquet yazdı ve okudu (1000 satır)
✅ Delta Lake: 2 sürüm · zaman yolculuğu (sürüm 0) 1000 satır
✅ Spark → Kafka okudu ('kit-dogrulama' konusunda 1 mesaj)
🎉 Spark tarafı çalışıyor.
```

🔴 **Bu çıktının ekran görüntüsü, proje raporunuzun ekinde istenir** ("Ek: ortam kanıtı").

---

## 3. Kitte ne var?

| Servis | Ne işe yarar | Bilgisayarınızdan adresi | Hafta |
|---|---|---|---|
| `kafka` | Olay günlüğü — Kafka 4.0, ZooKeeper'sız (KRaft), tek düğüm | `localhost:9092` | H10 |
| `s3` | S3 uyumlu nesne deposu (SeaweedFS); kovalar `ham`, `islenmis`, `tablolar` | `http://localhost:8333` | H4 |
| `spark` | Spark 3.5 tezgâhı: toplu ve akış işleri buradan çalışır; Kafka, S3 ve Delta Lake hazır | Spark UI: `http://localhost:4040` (iş çalışırken) | H6, H7, H9, H11 |
| `araclar` | Python araçları: veri üretici, doğrulama, DuckDB, arama örneği; ekibin panosu (`servis/pano_api.py`) | Pano: `http://localhost:8000` (ekip eklemesi) | — |
| `elasticsearch` | Arama ve log analitiği (`--profile arama`) | `http://localhost:9200` | H8 |
| `kibana` | Pano (`--profile pano`, isteğe bağlı; Elasticsearch'i de açar — Kibana yalnızca oradaki veriyi gösterir) | `http://localhost:5601` | H8 |
| `mongo` | Servis deposu örneği: MongoDB 7 (`--profile servis`, isteğe bağlı) | `mongodb://localhost:27017` | H8 |

**S3 erişim bilgileri** (yalnızca yerel geliştirme için): anahtar `bsm461`, gizli anahtar `bsm461-gizli`.

### Dosyalar

```
kit/
├── docker-compose.yml        bütün servisler
├── spark-defaults.conf       Spark'ın Kafka / S3 / Delta ayarları (her işe kendiliğinden uygulanır)
├── log4j2.properties         Spark'ın ekrana yazdığı günlükleri kısar
├── dogrula.sh                ortam denetimi
├── bin/spark-submit          spark-submit'in sessiz hâli: kütüphane yükleme iletilerini gizler (süzülmemiş çıktı: /opt/spark/bin/spark-submit)
├── araclar/
│   ├── uretici.py            ⭐ dört şablon için sahte veri — akış (Kafka) ya da toplu (S3)
│   ├── senaryo.py            grubunuzun senaryo kartı (gerçek sistem koşulları)
│   ├── grup.py               grup kodundan veri ayarlarını ve senaryoyu türetir
│   ├── arama_ornek.py        Elasticsearch: Türkçe analizörlü indeks + arama + toplama
│   ├── dogrula.py            dogrula.sh'nin çalıştırdığı denemeler
│   ├── kova_kur.py           S3 kovalarını oluşturur (kendiliğinden çalışır)
│   ├── ortak.py              adresler ve şablon tanımları
│   └── Dockerfile, s3.json   araç imajı ve S3 kimlik bilgileri
└── is/
    ├── toplu_is.py           ⭐ TOPLU HAT İSKELETİ — ham JSON → Parquet → Delta → sorgu + explain()
    ├── akis_iskelet.py       ⭐ AKIŞ HATTI İSKELETİ — Kafka → pencere + watermark → çıktı
    └── dogrula_spark.py      Spark denemesi (dogrula.sh --tam)
```

⭐ işaretli dosyalar **çalışır hâlde** gelir, ama içlerindeki `TODO` satırları sizin işinizdir.

---

## 4. Veri üretici

> 🔑 **Önce grup kodunuz:** üç üyenin öğrenci numaralarından **en küçüğü** (ör. `B231210001`). Üreticiyi her zaman
> `--grup <kodunuz>` ile çalıştırın: veriniz ve senaryonuz bu koddan türetilir, başka gruplarınkinden farklıdır.
> Aynı kod her seferinde **aynı veriyi** üretir. `--grup` vermezseniz yalnızca deneme amaçlı ÖRNEK veri üretilir.
>
> ```bash
> docker compose exec araclar python araclar/senaryo.py --grup <kodunuz> --sablon <şablon>   # senaryo kartınız
> ```

Dört şablonun her biri için gerçekçi olaylar üretir. **Bilerek kusurlu** veri üretir; çünkü gerçek veri öyledir
ve raporunuzda bu kusurları ele almanız beklenir.
Ayrıca veride gerçek sistemlerdeki gibi **desenler** vardır (saate ve güne bağlı değişimler, ani olaylar);
bunları kodda değil, **verinizde** gösterin — her bulgu bir sorgu ve bir ölçümle desteklenmeli. Satış şablonunda toplu üretim, ürünlerin başlangıç stoğunu
`s3://ham/satis_baslangic_stok.csv` dosyasına da yazar.

**Boyut tabloları.** Toplu üretim, olaylarla birleştirmeniz (join) için küçük tabloları da yazar:

| Şablon | Dosya (`s3://ham/boyut/<şablon>/`) | Join anahtarı | Sütunlar |
|---|---|---|---|
| `log` | `ip_bilgisi.csv` (2.000 satır) | `ip` | ulke, kurum_turu |
| `satis` | `urunler.csv` (500) · `magazalar.csv` (20) | `urun_id` · `magaza_id` | kategori, marka, birim_maliyet · sehir, metrekare |
| `iot` | `sensorler.csv` (200) | `sensor_id` | bolge, model, kurulum_yili |
| `haber` | `kaynaklar.csv` (6) | `kaynak` | tur, sehir, kurulus_yili |

**Üretici ayarları (akış).** Varsayılan `acks=all` ve idempotent üreticidir. Denemek için `--acks 0|1|all` ve
`--idempotent-kapali` (idempotent üretici yalnızca `acks=all` ile çalışır; başka değerde kendiliğinden kapanır).

```bash
# Akış: Kafka'ya sürekli olay (Ctrl+C ile durur)
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon log
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon iot --hiz 200 --sure 120

# Toplu: S3'e geçmiş günlerin verisi (o şablonun eski ham verisi önce silinir; üstüne eklemek için --ekle)
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon satis --toplu 2000000 --gun 14

# Tüm seçenekler
docker compose exec araclar python araclar/uretici.py --help
```

| Şablon | Kafka konusu | Anahtar | Alanlar |
|---|---|---|---|
| `log` | `web-loglari` | `ip` | olay_zamani, ip, yontem, yol, durum, bayt, sure_ms, ajan |
| `satis` | `satislar` | `urun_id` | olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur |
| `iot` | `sensorler` | `sensor_id` | olay_zamani, sensor_id, bolge, sicaklik, nem, titresim |
| `haber` | `haberler` | `kaynak` | olay_zamani, haber_id, kaynak, kategori, baslik, metin |

**Bilerek konan kusurlar:**

| Kusur | Varsayılan | Değiştirmek için | Hangi haftayla ilgili |
|---|---|---|---|
| **Çarpık anahtar:** birkaç anahtar olayların çoğunu üretir | hep açık | — | H3 sıcak nokta, H7 çarpıklık |
| **Geç olay** (yalnızca akışta): `olay_zamani` gönderildiği andan birkaç dakika önce | senaryo kartınızdaki oran ve gecikme | `--gec-orani 0.2` · `--gec-en-fazla-dk 10` | H11 watermark |
| **Tekrar:** aynı olay iki kez gönderilir (akışta) ya da yazılır (toplu) | %0,2 | `--tekrar-orani` | H10–H11 teslim garantisi, H3 idempotentlik |
| **Kirli kayıt:** eksik alan ya da boş değer | %0,2 | `--kirli-orani` | H4–H7 temizleme (Z10) |

Aynı grup kodu her çalıştırmada **aynı** veriyi üretir; ölçümlerinizi karşılaştırmak için ayrıca bir şey yapmanız gerekmez.

> ℹ️ Akışta üreticinin yazdığı "gönderilen" sayısına tekrar eden olaylar **dahil değildir**; Kafka'daki ve
> çıktınızdaki olay sayısı bu yüzden biraz fazla çıkabilir.

---

## 5. İşleri çalıştırmak

```bash
# Toplu hat (önce toplu veri üretin)
docker compose exec spark spark-submit is/toplu_is.py --sablon log

# Akış hattı (iki ayrı terminal)
docker compose exec araclar python araclar/uretici.py --grup <kodunuz> --sablon iot --hiz 50
docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot
#   çıktıyı S3'e yazmak için:  ... akis_iskelet.py --sablon iot --cikti s3

# Arama (şablon 1 ve 4)
docker compose --profile arama up -d
docker compose exec araclar python araclar/arama_ornek.py --sorgu "ihracatımızdan"

# Servis deposu örneği (MongoDB) — Python'dan pymongo ile: mongodb://mongo:27017
docker compose --profile servis up -d

# DuckDB ile S3'teki Parquet'i sorgulamak (araclar kapsayıcısında Python)
docker compose exec araclar python -c "import duckdb; c=duckdb.connect(); c.execute(\"INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path'; SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1'\"); print(c.sql(\"SELECT durum, count(*) FROM 's3://islenmis/log/*/*.parquet' GROUP BY 1 ORDER BY 2 DESC\"))"
```

Kendi dosyalarınızı `kit/is/` ya da `kit/` altındaki herhangi bir klasöre koyun; kapsayıcılar `kit/` klasörünü
`/kit` olarak görür. Bilgisayarınızda düzenlediğiniz dosya anında kapsayıcının içinde de değişir.

**Spark UI:** bir iş çalışırken `http://localhost:4040` adresini açın. Aşama, görev süresi dağılımı ve shuffle
boyutu burada görünür (H7). İş bitince arayüz de kapanır.

---

## 6. Durdurmak ve temizlemek

```bash
docker compose stop                                   # durdur, sonra "docker compose start" ile devam
docker compose --profile arama --profile pano --profile servis down      # kapsayıcıları kaldır — VERİ DURUR
docker compose --profile arama --profile pano --profile servis down -v   # kapsayıcıları ve BÜTÜN VERİYİ sil (geri alınamaz)
```

---

## 7. Sık karşılaşılan sorunlar

| Belirti | Neden | Çözüm |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop kapalı | Docker Desktop'ı açın, simgesi "running" olana kadar bekleyin |
| `port is already allocated` (9092, 8333, 9200, 5601, 4040, 27017) | Bilgisayarınızda başka bir program o portu kullanıyor | O programı kapatın ya da `docker-compose.yml`'de `"9092:9092"` gibi satırların **sol** tarafını değiştirin |
| Kafka ya da Elasticsearch hemen kapanıyor, günlükte `SIGILL` | Apple **M4** işlemcili Mac'lerde Docker içindeki Java'nın bilinen sorunu | Kit bu sorunu `-XX:UseSVE=0` ayarıyla zaten çözüyor. `docker-compose.yml`'deki `JAVA_TOOL_OPTIONS` / `CLI_JAVA_OPTS` satırlarını silmeyin |
| Elasticsearch `exited (137)` | Docker'a ayrılan bellek yetmiyor | Docker'ın belleğini 7 GB'a çıkarın ya da Kibana'yı açmayın |
| `dogrula.sh: /bin/bash^M: bad interpreter` | Dosya Windows satır sonlarıyla kaydedilmiş | Dosyayı LF satır sonuyla kaydedin, ya da `docker compose exec araclar python araclar/dogrula.py` kullanın |
| Spark ilk çalıştırmada uzun süre bekliyor | Kütüphaneler indiriliyor (~300 MB) | Bir kez olur; sonra önbellekten gelir |
| Spark: `No writable volumes` / `Status Code: 500` S3 hatası | S3 diski dolu | `docker system df` ile yer açın; gerekirse `down -v` (veri silinir) |
| Akış işi hiçbir şey yazmıyor | Üretici çalışmıyor ya da konu adı yanlış | Üreticinin çalıştığı terminale bakın; `--sablon` iki tarafta aynı olmalı |
| Pencere sonuçları "eksik" | Watermark geç olayları atıyor | Bu bir hata değil, **sizin karar vermeniz gereken** ödünleşim (H11) |


---

## 8. Bilinçli sadeleştirmeler — raporunuzda tartışın

Kit **tek bilgisayarda** çalışmak için sadeleştirildi. Gerçek bir sistemde bunların hepsi farklıdır, ve
"Bu sistem nerede kırılır?" bölümünüz için iyi başlangıç noktalarıdır:

- Kafka **tek düğüm, tek kopya** (`replication factor = 1`): düğüm ölürse veri gider. Üretimde 3 olur (H3, H10).
- S3 **tek düğüm**: çoğaltma yok (H3, H4).
- Spark `local[*]` kipinde: sürücü ve yürütücüler aynı süreçte; gerçek küme yok (H6).
- Elasticsearch **tek düğüm, replika 0**: küme sarı ya da yeşil görünür, ama kopyası yoktur (H8, H3).
- Güvenlik **kapalı**: şifre ve TLS yok. Asla internete açık bir makinede böyle çalıştırmayın.

## Sıfırdan çalıştırma — Grup B231210065 · Şablon 3 IoT

Bu bölüm bizim hattımızı boş bir makinede baştan sona ayağa kaldırır. Sıra önemli: **akış (A1) toplu hattın ürettiği eşik tablosunu
(`iot_esik`) okur**, pano da toplu özetleri MongoDB'den okur. Komutlar depo klasöründe çalıştırılır.

```bash
# 0) Depo ve altyapı (ilk seferde imajlar ve Spark kütüphaneleri iner: 10–20 dk)
git clone https://github.com/MaviMakumba/BSM461_Proje_1A_B231210065.git
cd BSM461_Proje_1A_B231210065
docker compose up -d                       # kafka, s3, spark, araclar
docker compose --profile servis up -d      # + MongoDB (pano ve servis deposu için)
docker compose exec araclar python araclar/dogrula.py

# 1) Toplu veri: 3.000.000 ölçüm, 14 gün (aynı komut her makinede aynı veriyi üretir, K-15)
docker compose exec araclar python araclar/uretici.py --grup B231210065 --sablon iot --toplu 3000000 --gun 14 --son-gun 2026-11-23

# 2) Toplu hat (Spark): temizleme → eşik tablosu → T1/T2 analizleri
docker compose exec spark spark-submit is/z10_temizle.py      # ham JSONL → s3a://islenmis/iot/temiz (Parquet) + karantina (Z10)
docker compose exec spark spark-submit is/iot_esik.py         # → s3a://tablolar/iot_esik (Delta, 504 satır; A1 bunu okur)
docker compose exec spark spark-submit is/iot_t1_t2.py        # → s3a://tablolar/iot_t1, iot_t2 (Delta)

# 3) Servis deposu ve pano
docker compose exec araclar python servis/z6_mongo_yukle_olcum.py   # özetler → MongoDB bsm461 (sensor_ozet, bolge_saat_ozet) + gecikme ölçümü
docker compose exec -d araclar python servis/pano_api.py            # pano: http://localhost:8000

# 4) Akış hattı (ayrı terminaller; ayrıntı aşağıda "Akış hattımız")
docker compose exec araclar python is/akis/konu_hazirla.py --sil-checkpoint
docker compose exec spark spark-submit is/akis/a1_anomali.py
docker compose exec spark spark-submit is/akis/a2_susan.py
docker compose exec araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000
```

**Beklenen sonuç:** 1. adım `3.000.000` kayıt yazar. `z10_temizle.py` temiz `2.987.912` kayıt bildirir. `iot_esik` 504 satır,
`iot_t1` 2.352 satır, `iot_t2` 39 satır olur. Akışta A1 ve A2 her yığında satır basar; pano A1/A2 kartlarını ~30–50 s içinde doldurur.
`z10_temizle.py` sonucu terminale yazar. Ham ve temiz katmanların boyut ve DuckDB sayım süreleri için temizlemeden sonra `docker compose exec -T araclar python analiz/z10_depolama_olcum.py` çalıştırın. Bu iki komut arşivlenen `kanit/c_z10_temizleme_ozeti.txt` dosyasını korur. `z6_mongo_yukle_olcum.py` çalıştırılırsa `kanit/c_z6_servis_gecikme.txt` test kopyasında güncellenir. Süreler makineye göre değişir.

**Denendi (8 Ara, B):** taze klon ve boş volume'larla bu adımlar sırayla çalıştı; sayılar kanıtla aynı çıktı (`kanit/b9/sifirdan-deneme.txt`).

**Bellek:** Kitin sınırı 6,62 GiB. Spark işlerini **teker teker** çalıştırın; akışta A1 + A2 birlikte Spark kapsayıcısında en çok
4,46 GiB kullanır. Kibana'yı ve Elasticsearch'ü açmayın (bu proje kullanmıyor).

**Canlı gösterimin ekran kaydı** (Kafka kesintisi ve dönüşü, 82,7 s; `kanit/b9/`):
[Google Drive](https://drive.google.com/file/d/1wQflebdRRQzBjDbK6AbE0fs190VJ-zuY/view?usp=drivesdk)

## Toplu hat ve depolama deneyleri — Rol A

Önce [sıfırdan çalıştırma bölümündeki](#sıfırdan-çalıştırma--grup-b231210065--şablon-3-iot) 0–2. adımları tamamlayın. Deneyler için ayrı bir kurulum kullanın. `z2`, `z4`, `z5` ve `z7` deney betikleri çalışma kopyasındaki `kanit/olcum/A.csv` ve ilgili günlükleri günceller. Depodaki teslim ölçümlerini korumak için tekrarları ayrı bir klonda yapın.

| Yönerge | Komut (`docker compose exec -T spark spark-submit` ile) | Depodaki kanıt |
|---|---|---|
| Z2 biçim ve kodek | `is/z2_olcum.py` | [Üç tekrar ve dosya boyutları](kanit/z2-k15-olcum.txt) |
| Z4 compaction | `is/z4_compaction.py` | [280 → 14 dosya ve partition pruning](kanit/z4-compaction-olcum.txt) |
| Z5 Spark optimizasyonu (Z4 ve `iot_t1` sonrası) | `--master 'local[8]' --driver-memory 4g is/z5_spark_opt.py` | [Üç yapılandırma](kanit/z5-spark-opt-olcum.txt), [explain](kanit/z5-explain-planlari.txt), [Spark UI](kanit/z5-spark-ui-baz-karsilastirma.png) |
| Z7 Delta Lake (Z4 sonrası) | `--master 'local[4]' --driver-memory 2g is/z7_delta_deney.py` | [Yarım yazma, time travel ve RESTORE](kanit/z7-delta-deney.txt) |
| Z11 S3 kesintisi (Z4 ve ortak Delta tabloları sonrası) | [Üç fazın komutları](kanit/kirilma-deneyi.md#rol-a--z11-s3-kesinti-deneyi) | [2 Aralık kesinti ve toparlanma kaydı](kanit/z11-kirilma-deney.txt) |

Toplu iş çıkışları `iot_esik` (504), `iot_t1` (2.352) ve `iot_t2` (39) satırdır. T2'nin eksik ölçüm oranında beklenen değer, 200 sensörün gerçekleşen ölçüm sayısı medyanından türetilir. Bu oran, akış hattının Kafka teslim kaybı metriğinden ayrı hesaplanır.

Üye bazlı kaynaklar [A.csv](kanit/olcum/A.csv), [B.csv](kanit/olcum/B.csv) ve [C.csv](kanit/olcum/C.csv), yönergeye uygun ortak tablo [kanit/olcumler.csv](kanit/olcumler.csv). C satırları kaynak günlükteki ölçümleri özetler. Grafiklerin veri özeti [T1/T2](kanit/c_t1_t2_grafik_veri.txt) dosyasındadır.

## Rapor kapağı ve teslim

SABIS'e rapor ve sunum PDF'lerini ekipten bir üye yükler. Raporun ana metni kapak dahil en fazla 25 sayfadır. İlk sunum slaytı doldurulmuş omurga şemasıdır. Ekip teslim commit'ini belirleyip `teslim` etiketini oluşturup gönderdikten sonra, o commit'in temiz checkout'unda Windows, Microsoft Edge ve Python (`markdown`, `pypdf`) ile çalıştırın:

```powershell
python rapor/derle_pdf.py --teslim --cikti-dizini ../bsm461-sabis
git rev-parse 'refs/tags/teslim^{commit}'
```

Son komutun 40 karakterli çıktısını `BSM461_Proje_1A_B231210065.pdf` kapağıyla karşılaştırın. SABIS'e giden PDF'yi repo dışında derleyin, böylece çıktı dosyasını yazmak etiketlenen ağaçta yeni bir değişiklik gerektirmez. Katkı beyanındaki üç adı ve ekip onaylarını teslimden önce doğrulayın.

## Kitten farklarımız (Grup B231210065 · Şablon 3 IoT)

Kiti olduğu gibi kullanıyoruz; aşağıdaki değişiklikler dışında. Her birinin gerekçesi karar defterinde.

| Değişiklik | Neden | Karar |
|---|---|---|
| Hocanın 24 Kas güncellemesi (`KAFKA_LOG_DIRS`) alındı | Konteyner yeniden yaratılınca Kafka konuları kayboluyordu | `notlar/B/B-karar-defteri.md` K-01 |
| S3 healthcheck `localhost` → `s3` | SeaweedFS yalnızca IPv4 dinliyor, konteynerde `localhost` önce IPv6'ya (`::1`) çözülüyor → `unhealthy` | K-02 |
| `araclar` servisine `8000:8000` portu | Ekip panosu ve REST API (`servis/pano_api.py`) | `notlar/C/C-karar-defteri.md` |
| `uretici.py --son-gun YYYY-AA-GG` seçeneği | Toplu verinin günleri "bugünden geriye" sayılıyordu → aynı `--grup` farklı günde farklı veri üretiyordu. Varsayılan davranış değişmedi | K-15 |
| `spark-defaults.conf`: `spark.hadoop.fs.s3a.directory.marker.retention keep` | Spark her dosya yazışından sonra üst klasörlerin "dizin işaretlerini" siliyor; paralel yazmalarda SeaweedFS'te çakışıyor. Ölçüm: 8 paralel yazmada işlem başına 511 → 43 ms, A1 yığını (checkpoint S3'te) 12 s → 0,95 s | K-18 |
| `uretici.py` akış kipi: kuyruk dolunca **bekler** (kitte çöküyordu), her mesajın **teslim raporu** (`✓ teslim:` satırı), yerel kuyruk **500.000** mesaj (`--kuyruk-mesaj`; kit 100.000), kapanışta 60 s bekler (`--flush-s`; kit 10). `--eski-davranis` kitin çöken hâlini yeniden üretir | Kafka 90 s kapalı kalınca kitin üreticisi 53,5. saniyede `BufferError: Queue full` ile çöktü ve kuyruktaki 100.000 mesaj kayboldu; düzeltmeden sonra aynı kesintide kayıp 0 | K-17 |
| `araclar` imajı `bsm461-araclar:3` (kit `:2`) | Dockerfile DuckDB'nin `delta` eklentisini imaja gömüyor (pano canlı A1/A2'yi `delta_scan` ile okur). Etiket aynı kalırsa kiti önceden kurmuş makinede `docker compose up -d` eski imajı kullanır, pano canlı veriyi gösteremez (sıfırdan denemede bulundu, `kanit/b9/sifirdan-deneme.txt`) | 8 Ara (B) |
| `konu_hazirla.py --zaman-tipi LogAppendTime` seçeneği | Deneyde gerçek varış anını ölçmek için (Kafka damgayı yazınca basar). Varsayılan değişmedi (CreateTime) | K-17 |

**Projedeki tüm sayıların üretildiği toplu veri** (her makinede, her gün aynı veri — 24 Kas üretimiyle birebir aynı olduğu sha256 ile doğrulandı):

```bash
docker compose exec araclar python araclar/uretici.py --grup B231210065 --sablon iot --toplu 3000000 --gun 14 --son-gun 2026-11-23
```

## Akış hattımız (B · Z8): Kafka → Spark → Delta

İki akış sorusu, iki ayrı Spark uygulaması. İkisi de **hızlı yol** (uyarı, 2 s'de bir, konsola) ve **kayıt yolu** (Delta tablosu, 30 s'de bir)
olarak ayrılmıştır. Her 2 s'de tabloya yazmak yığını 1,2 s'den 16–17 s'ye çıkarıp 5 s'lik uyarı şartını bozuyordu (K-11a).

```bash
# 0) (İsteğe bağlı) temiz başlangıç: Kafka konusunu, akış checkpoint'lerini ve A2'nin hafıza tablosunu sıfırla
docker compose exec araclar python is/akis/konu_hazirla.py --sil-checkpoint

# 1) A1 — son 10 dk normal dışı sensör (iki ayrı terminal)
docker compose exec spark spark-submit is/akis/a1_anomali.py
# 2) A2 — susan (veri göndermeyen) sensör
docker compose exec spark spark-submit is/akis/a2_susan.py
# 3) Veri
docker compose exec araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000
```

| Tablo | Satır | Anahtar | Önemli sütunlar |
|---|---|---|---|
| `s3a://tablolar/akis_iot_a1` | 10 dk rapor penceresi × sensör | (`pencere_bas`, `anahtar`) | `deger` = 10 dk sıçrama oranı (%) · `olcum_sayisi`, `anomali_sayisi` (10 dk) · `esik_asildi` = 1 dk kuralı en az bir kez tetiklendi · `en_kotu_dk_oran`, `_bas`, `_olcum`, `_anomali` · `bolge` · `guncellendi` |
| `s3a://tablolar/akis_iot_a2` | sensör başına 1 (200 satır) | `anahtar` | `son_gorulme` · `esik_asildi` = şu an susuyor · `deger` = kaç saniyedir susuyor · `pencere_bit` = "şimdi" (en yeni olay saati) · `bolge` |

- **Okurken `delta_scan` kullanın** (DuckDB: `SELECT * FROM delta_scan('s3://tablolar/akis_iot_a1')`). Tablolar MERGE ile güncellendiği için
  klasördeki `*.parquet` dosyalarını düz okumak eski sürümleri de getirir (ölçüldü: 200 ↔ 100 satır).
- Alarm için `esik_asildi`'yi kullanın; `deger` eşik değildir (A1'de eşik 1 dk pencerede: oran > %1 **ve** ≥ 15 sıçrama).
- Checkpoint'ler `s3a://islenmis/_checkpoint/iot/` altında kalıcıdır: iş yeniden başlarsa kaldığı yerden devam eder. **Kafka konusunu
  sıfırlarsanız checkpoint'i de sıfırlayın** (`--sil-checkpoint`), yoksa iş artık var olmayan ofsetleri arar. Bu seçenek `akis_iot_a2`'yi
  de siler (eski "son görülme" kalırsa ilk yığında toplu yanlış alarm çıkar); `akis_iot_a1` (geçmiş) silinmez.
- A1 birebir tekrar eden mesajları **tabloya yazarken** ayıklar (ham mesajın özeti + olay saati, K-12). **Canlı uyarı yolunda ayıklamaz**
  (K-19, B8 tepe yük: kartın 1,85 katı hızda ayıklama uyarıyı 5,74 s'ye geciktirdi; kaldırınca 20/20 ≤ 4,30 s). Konsoldaki oran bu yüzden
  tekrar oranı kadar şişik olabilir, karar değişmez (ölçüm: 3.459 ↔ 3.454 sıçrama). Eski davranış: `--uyari-tekrar ayni`. Bu sorgunun
  checkpoint'i ayrıdır (`…/a1-oran-hamuyari`; `--sil-checkpoint` onu da siler).
- **Hız sınırı (K-19, ölçüldü):** kartın 2,79 katında (5.575/s) A1'in 1 GB sürücü belleği ~15 dk'da doluyor (`OutOfMemoryError`) ve A1
  kapanıyor; A2 etkilenmedi. Kartın hızında (2.000/s, tepe 4.000/s) sorun yok. A2 başlarken son durumunu `akis_iot_a2`'den, A1
  "zaten uyarılan" sensörleri `akis_iot_a1`'den geri okur (K-14). Teslim garantisi (K-14, 3 × kill -9 ile ölçüldü): tabloya etkisi **tam bir
  kez** (MERGE üzerine yazar; kayıp 0, çift 0), konsol uyarısı **en az bir kez** (çökme uyarıdan sonraki ~30 s içindeyse tekrar basılabilir).
- A1'in watermark'ı 2,5 dk (K-13): 2,5 dk'dan geç gelen ölçüm sayılmaz. Ölçümde (geç oranı %30, en geç 120 s) kayıp 0. Geç
  ölçümler yine de tabloya en çok 30 s sonra yansır (tablo 30 s'de bir yazılır).
- A2 sensörü son ölçümünden 3 s sonra "susuyor" sayar ve 1 s'de bir yoklar (K-10b): koşu ortasındaki susmalar 4,2–4,4 s'de yakalanır.
- **Kafka ya da hat kesilirse (K-17, B8'de ölçüldü):** Sorgu düşerse (Kafka ~1 dk'dan uzun yoksa Spark'ın Kafka bağlantısı hata verip sorguyu
  bitiriyor) A1 ve A2 kendini 5 s sonra **aynı checkpoint'ten yeniden başlatır** (`⛔ sorgu düştü` / `↻ sorgu yeniden başladı` satırları;
  `--yeniden-s`). A2 10 s boyunca hiç veri görmezse **tek** bir `⛔ veri hattı sessiz` uyarısı basar, veri dönünce `✅ veri hattı döndü` —
  Kafka kesintisi 200 sensör için "sustu" alarmına dönüşmez (`--hat-esik-s`). Ölçüm: 90 s Kafka kesintisinde kayıp 0, yanlış alarm 0.
- Üretici kapanışta `✓ teslim: Kafka onayladı N mesaj · teslim hatası … · kapanışta kuyrukta kalan (kayıp) …` yazar; `✓ toplam` satırı
  (kitten) yalnız üretilen olayı sayar, Kafka'ya ulaşanı değil.
- Deney betikleri (`is/olcum/b*.sh`) gerçek tablolara yazmaz (`--sink yok` ya da `_dog_*`, `_k13_*`, `_b8_*` deney tabloları, deney checkpoint'i).
  B8 deneyleri Kafka konusunu `LogAppendTime` ile kurar; canlı kullanımdan önce `konu_hazirla.py --sil-checkpoint` konuyu varsayılana döndürür.
- A1'in yığınları 2 s'yi sürekli aşıyorsa (`Current batch is falling behind … spent 10000+ ms`) `spark-defaults.conf`'taki K-18 satırının
  konteynerde göründüğünü denetleyin: `docker compose exec spark grep marker /opt/spark/conf/spark-defaults.conf`.
- Bellek: A1 + A2 birlikte Spark kapsayıcısında en çok 4,46 GiB (K-10b ayarıyla; `kanit/b6/k10b1-bellek.csv`; B5'te 4,33 GiB); bütün kit sınırı 6,62 GiB.
