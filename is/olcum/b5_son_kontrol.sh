#!/usr/bin/env bash
# B5 son kontrol — A1 + A2 VARSAYILAN ayarlarla (gerçek tablolar akis_iot_a1/_a2, kalıcı S3 checkpoint) kısa koşu.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b5_son_kontrol.sh [sure_s=180]
# Sıra: konu + checkpoint sıfırlanır, akış tabloları silinir → A1 + A2 (varsayılan) → üretici <sure> s → dur dosyası
#       → tablolar delta_scan ile okunur (kanit/b5/son-kontrol.txt).
set -u
cd "$(dirname "$0")/../.."
SURE=${1:-180}
H1="kanit/b5/.hazir-son-a1"; H2="kanit/b5/.hazir-son-a2"; DUR="kanit/b5/.dur-son"
rm -f "$H1" "$H2" "$DUR"
export MSYS_NO_PATHCONV=1
docker compose exec -T araclar python is/akis/konu_hazirla.py --sil-checkpoint
for t in akis_iot_a1/ akis_iot_a2/; do docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "$t"; done
docker compose exec -T spark spark-submit is/akis/a1_anomali.py --etiket son --sure 7200 --hazir-dosyasi "$H1" --dur-dosyasi "$DUR" \
  > kanit/b5/a1-son.log 2>&1 &
P1=$!
docker compose exec -T spark spark-submit is/akis/a2_susan.py --etiket son --sure 7200 --hazir-dosyasi "$H2" --dur-dosyasi "$DUR" \
  > kanit/b5/a2-son.log 2>&1 &
P2=$!
until [ -f "$H1" ] && [ -f "$H2" ]; do sleep 1; done
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure "$SURE" > kanit/b5/uretici-son.log 2>&1
sleep 40                              # kayıt yolu (30 s) son durumu yazsın
touch "$DUR"
wait "$P1" "$P2" 2>/dev/null
rm -f "$H1" "$H2" "$DUR"
docker compose exec -T araclar python -X utf8 - > kanit/b5/son-kontrol.txt <<'PY'
import duckdb
c = duckdb.connect(); c.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
c.execute("CREATE SECRET (TYPE s3, KEY_ID 'bsm461', SECRET 'bsm461-gizli', ENDPOINT 's3:8333', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')")
print("# B5 son kontrol · varsayılan ayarlar · DuckDB delta_scan")
for t in ("akis_iot_a1", "akis_iot_a2"):
    print(f"\n## {t}")
    print(c.sql(f"DESCRIBE SELECT * FROM delta_scan('s3://tablolar/{t}')").fetchall())
print(c.sql("SELECT strftime(pencere_bas, '%H:%M') pencere, count(*) satir, sum(olcum_sayisi) olcum, sum(esik_asildi::INT) alarm, "
            "count(*) FILTER (WHERE deger IS NULL OR en_kotu_dk_oran IS NULL) bos FROM delta_scan('s3://tablolar/akis_iot_a1') GROUP BY 1 ORDER BY 1"))
print(c.sql("SELECT count(*) satir, sum(esik_asildi::INT) susan, max(pencere_bit) simdi, max(guncellendi) son_yazma FROM delta_scan('s3://tablolar/akis_iot_a2')"))
PY
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py say islenmis _checkpoint/iot/ "checkpoint" >> kanit/b5/son-kontrol.txt
echo "[son] $(grep -o 'toplam [0-9.]*' kanit/b5/uretici-son.log)" >> kanit/b5/son-kontrol.txt
cat kanit/b5/son-kontrol.txt
