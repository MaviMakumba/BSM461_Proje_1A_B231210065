# Bölüm 3 — Veri Sözleşmesi, Kalite Temizliği ve Sıcak Nokta Analizi (Üye C)

## 3.1 Veri Sözleşmesi ve Kirli Veri Temizliği (Z10)
K-15 kanonik ham verisi (`2026-11-10..2026-11-23`, `3.000.000` satır) üzerinde Spark 3.5 ile uygulanan temizleme ve boyut zenginleştirme (`sensorler.csv`) sonuçları (`kanit/c_z10_temizleme_ozeti.txt`):

| Aşama | Kayıt Sayısı | Oran | Açıklama |
| :--- | :---: | :---: | :--- |
| Ham giriş (`s3://ham/iot`) | `3.000.000` | `%100,000` | 14 günlük JSONL ham telemetri |
| Silinen tam tekrar (duplicate) | `-6.050` | `%0,202` | Tüm sütunlar üzerinden birebir tekrar |
| Karantinaya alınan kayıt | `-6.038` | `%0,201` | Null `sensor_id`/ölçüm veya fiziksel sınır dışı (`s3://islenmis/iot/karantina`) |
| **Temiz + zenginleştirilmiş** | **`2.987.912`** | **`%99,597`** | `s3://islenmis/iot/temiz` (Parquet) |
| └─ Sabit eşikli uç değer işaretli | `9.235` | `%0,309` | Sıcaklık `> 50 °C` veya titreşim `> 2,5` (`TX-200` arızalı grup) |

- **Katman karşılaştırması:** Ham JSONL (`3.000.000` satır, `410,66 MiB`) ve temiz/zenginleştirilmiş Parquet (`2.987.912` satır, `77,14 MiB`) arasında **`%81,2` boyut azalması** gözlendi. DuckDB `COUNT(*)` süreleri sırasıyla `1,05 sn` ve `0,22 sn` (`4,8×`). Sorgu ve katman farkları bu orana dahildir. Eşit satırlı kodek deneyi Z2'de verilmiştir. Yeniden ölçüm betiği `analiz/z10_depolama_olcum.py`.
- **Ne yaptık?** Birebir tekrarları **attık** (aynı olayın ikinci kopyası bilgi taşımaz). Eksik alanlı ve fiziksel sınır dışı kayıtları **silmedik, ayırdık**: `s3://islenmis/iot/karantina` altında duruyorlar, kural değişirse geri alınabilirler. Hiçbir değeri tahminle **düzeltmedik**; uç değerleri de atmadık, `anomali_bayragi` ile işaretledik (arıza bilgisi taşıyorlar).

## 3.2 Sıcak Nokta (Data Skew) ve Tuzlama Analizi (Z3)
`200` sensör anahtarı üzerindeki olay dağılımı ölçüldüğünde (`kanit/c_z3_sicak_nokta.txt`):
- En az olay: **`10.673`**, ortanca: **`15.382`**, en çok: **`15.777`** (`sensor-163`).
- Çarpıklık oranı (`en çok / ortanca`) yalnızca **`1,03×`** çıkmıştır.
- Spark 3.5 (`AQE kapalı`, `16` shuffle bölümü) üzerinde tuzlamasız toplama **`1,97 sn`**, `N=10` iki aşamalı tuzlamalı toplama ise **`2,24 sn`** (`+0,26 sn` ek shuffle maliyeti) sürmüştür. Belirgin bir anahtar çarpıklığı olmadığı için üretim hattında tuzlama uygulanmamıştır.

## 3.3 KVKK notu (Z10)
**Soru:** Veri sözlüğümüzde (Ek, Tablo Ek.1) kişiyi tanımlayabilecek bir alan var mı?

- **Doğrudan kimlik yok.** Ham olayda `olay_zamani`, `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim`; boyut tablosunda `model`, `kurulum_yili` var. Ad, T.C. kimlik no, telefon, IP adresi ya da cihaz MAC adresi tutulmuyor (veri sözlüğü, `kanit/c_tani_olcek_kirli.txt`).
- **Dolaylı risk `sensor_id` + `olay_zamani`'da.** Sensörler işletmenin cihazlarıdır; bir sensör bir kişiye (ör. tek kişinin çalıştığı makine, bir evdeki cihaz) bağlanabilirse, o sensörün susması ya da ölçüm deseni kişinin orada olup olmadığını gösterebilir. KVKK md. 3'e göre "kimliği belirlenebilir" kişiye ait her bilgi kişisel veridir; bu durumda bu ikili kişisel veri sayılır. (yorum)
- **Konum kaba tutuluyor.** `bolge` 7 coğrafi bölge düzeyinde; adres ya da koordinat yok.

**Ne yapıyoruz / ne yaparız:**
| Alan | Kitte (bugün) | Üretimde |
| :--- | :--- | :--- |
| `sensor_id` | Takma ad gibi (`sensor-097`); sensör ↔ kişi/adres eşlemesi sistemde **hiç tutulmuyor** | Bir kişiye bağlanan sensörler için anahtarlı özet (HMAC) ile takma ad; eşleme tablosu ayrı ve erişimi kısıtlı tutulur (öneri; uygulanmadı) |
| `olay_zamani` | Milisaniye hassasiyetinde saklanıyor (A1/A2 bunu gerektiriyor) | Ham veri kartın 30 gününden sonra silinir; panoda ve toplu özetlerde saatlik düzeye indirilir (T1 zaten saatlik) |
| `bolge` | 7 bölge | Daha ince konum eklenmez |
| Erişim | Kafka, S3 ve MongoDB'de güvenlik kapalı (Tablo 3.2) | TLS + kimlik doğrulama; kişisel veri sayılan tablolar için rol tabanlı erişim (öneri; uygulanmadı) |

**Sonuç:** Bu veri kümesinde maskelenecek doğrudan kişisel alan yok; tek risk sensörün bir kişiye bağlanması. Bu yüzden eşlemeyi hiç saklamamayı seçtik; bağlanması gerekirse takma ad + saklama süresi + erişim kısıtı uygularız.

## 3.4 İki toplu sorunun grafikleri (T1, T2)
Grafikler A'nın Delta tablolarından (`iot_t1`, `iot_t2`) `is/c_grafik_uret.py` ile çizildi; grafiklerdeki sayıların metin dökümü `kanit/c_t1_t2_grafik_veri.txt`.

![Şekil 10.1 — T1: bölge × saat ortalama sıcaklık, nem, titreşim](../kanit/c_t1_grafik.png)

*Şekil 10.1 — Bulgu: Yedi bölgenin hepsinde sıcaklık gün içinde aynı biçimde yaklaşık 8 °C salınıyor (en düşük 00 UTC, en yüksek 12–13 UTC); bölgeler arasındaki fark (Akdeniz 25,5–33,5 °C, Doğu Anadolu 7,0–15,0 °C) gün içi farktan büyük. Nem ve titreşim gün içinde değişmiyor.*

![Şekil 10.2 — T2: model × kurulum yılı anomali ve veri kaybı oranı](../kanit/c_t2_grafik.png)

*Şekil 10.2 — Bulgu: Anomali oranı yalnız TX-200'de yüksek (model geneli %1,125; 2022 kurulumlu %1,69, 2020 kurulumlu %1,62), diğer bütün model–yıl gruplarında %0,26–0,33. Veri kaybı ise modele bağlı değil, tek tek gruplarda yoğunlaşıyor: SN-10 2025 %27,3 (tek sensör), SN-12 2023 %17,7, TX-100 2020 %14,9.*

