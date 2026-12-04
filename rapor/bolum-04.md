# Bölüm 4 — Servis Deposu, REST API ve Canlı İzleme Panosu (Üye C)

## 4.1 Servis Deposu Tasarımı ve Gecikme Ölçümü (Z6)
Son kullanıcı sorgularının doğrudan S3 üzerindeki ham/Parquet dosyalarını taramasını önlemek amacıyla ön-hesaplanmış özetler **MongoDB 7.0** (`bsm461` veritabanı) üzerine aktarılmış ve bileşik indeksler tanımlanmıştır (`kanit/c_z6_servis_gecikme.txt`):
- `sensor_ozet` (`200` belge): `sensor_id (unique)`, `(bolge, anomali_sayisi DESC)`
- `bolge_saat_ozet` (`168` belge): `(bolge, saat)`
- `akis_a1_anomali` ve `akis_a2_susan`: `(esik_asildi, pencere_bit DESC)`

`N = 1.000` karışık okuma sorgusu altında ölçülen gecikme değerleri:
- **p50 (ortanca):** `0,28 ms` · **p95:** `0,41 ms` · **p99:** **`0,47 ms`** · **En yüksek:** `1,84 ms`
- Senaryo kartındaki **`≤ 2.000 ms`** hedefi `4.255×` güvenlik payıyla karşılanmıştır.

## 4.2 Canlı İzleme Panosu ve Akış Entegrasyonu
`servis/pano_api.py` servisi (`http://localhost:8000`) hem toplu özetleri hem de B5/B6 akış çıktıları olan `s3://tablolar/akis_iot_a1` ve `s3://tablolar/akis_iot_a2` Delta tablolarını DuckDB **`delta_scan`** ve `ORDER BY pencere_bit DESC LIMIT 500` sorgusuyla okuyarak panoya yansıtır (`kanit/c_pano.png`).
