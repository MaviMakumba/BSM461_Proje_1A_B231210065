#!/usr/bin/env bash
# B6 / K-10b — A2 tavanını düşürme: dog1 (b5_dogrulama_deneyi.sh) ile AYNI düzen, yalnız A2'nin yığın aralığı (T) ve eşiği (E) değişir.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b6_k10b_deneyi.sh <etiket> <a2_trigger_s> <a2_esik_s> [konumlar=5,300] [atak_sure=30]
# Neden: benzetim (is/olcum/b6_k10b_benzetim.py → kanit/b6/k10b-benzetim.txt) gecikme ≈ E + (0…T) + işleme payı diyor; işleme payı
#        yalnız canlıda ölçülür (T küçülünce yığınlar arka arkaya gelir, A1 ile CPU paylaşılır). A1 dog1'deki gibi çalışır (yük + kendi doğrulaması).
# Çıktılar: kanit/b6/{a1,a2}-<etiket>.log, a1-sonuc-<etiket>.txt, a2-sonuc-<etiket>.txt, akis-bosluk-<etiket>.txt, <etiket>-bellek.csv,
#           kanit/b6/k10b-yiginlar.csv (yığın süreleri). A2 alarmları kanit/b4/a2-alarmlar.csv'ye (b4_a2_analiz.py oradan okur).
set -u
cd "$(dirname "$0")/../.."
ET=$1; TRG=$2; ESIK=$3; KONUM=${4:-5,300}; ASURE=${5:-30}
H1="kanit/b6/.hazir-$ET-a1"; H2="kanit/b6/.hazir-$ET-a2"; DUR="kanit/b6/.dur-$ET"
rm -f "$H1" "$H2" "$DUR"
export MSYS_NO_PATHCONV=1
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
for t in "_dog_a1_$ET/" "_dog_a2_$ET/"; do docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "$t"; done
( echo "zaman,konteyner,bellek,cpu"; while [ ! -f "$DUR" ]; do
    docker stats --no-stream --format "{{.Name}},{{.MemUsage}},{{.CPUPerc}}" | sed "s/^/$(date -u +%H:%M:%S),/"; sleep 10; done
) > "kanit/b6/$ET-bellek.csv" 2>/dev/null &
BP=$!
docker compose exec -T spark spark-submit is/akis/a1_anomali.py --mod oran --trigger 2 --etiket "$ET" --sink merge \
  --tablo "s3a://tablolar/_dog_a1_$ET" --checkpoint gecici --tablo-trigger 30 \
  --uyari-kayit kanit/b3/enjeksiyon-uyarilar.csv --ilerleme-kayit kanit/b6/k10b-yiginlar.csv \
  --sure 7200 --hazir-dosyasi "$H1" --dur-dosyasi "$DUR" > "kanit/b6/a1-$ET.log" 2>&1 &
P1=$!
docker compose exec -T spark spark-submit is/akis/a2_susan.py --mod tablo --trigger "$TRG" --esik-s "$ESIK" --yok-say sensor-001 --sink merge \
  --tablo "s3a://tablolar/_dog_a2_$ET" --checkpoint gecici --tablo-aralik 30 \
  --alarm-kayit kanit/b4/a2-alarmlar.csv --ilerleme-kayit kanit/b6/k10b-yiginlar.csv \
  --etiket "$ET" --sure 7200 --hazir-dosyasi "$H2" --dur-dosyasi "$DUR" > "kanit/b6/a2-$ET.log" 2>&1 &
P2=$!
until [ -f "$H1" ] && [ -f "$H2" ]; do sleep 1; done
SIMDI=$(date +%s)
ILK=$(( (SIMDI + 120 + 599) / 600 * 600 ))
N=$(echo "$KONUM" | tr ',' '\n' | wc -l); SONK=$(echo "$KONUM" | tr ',' '\n' | tail -1)
BITIS=$(( ILK + (N - 1) * 600 + SONK + ${ASURE%.*} + 60 ))
echo "[$ET] A1 + A2 hazır · ilk atak penceresi $(date -u -d @$ILK +%H:%M) UTC · bitiş $(date -u -d @$BITIS +%H:%M:%S) UTC"
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure $(( BITIS - SIMDI )) \
  > "kanit/b6/uretici-$ET.log" 2>&1 &
UP=$!
docker compose exec -T araclar python -X utf8 is/olcum/b3_ariza_enjeksiyonu.py --ilk-pencere "$ILK" --konumlar "$KONUM" \
  --atak-sure "$ASURE" --etiket "$ET" 2>&1 | tee "kanit/b6/enjeksiyon-$ET.log"
wait "$UP"
sleep 10                              # son yığınlar işlensin
touch "$DUR"
wait "$P1" "$P2" 2>/dev/null
wait "$BP" 2>/dev/null
rm -f "$H1" "$H2" "$DUR"
echo "[$ET] işler kapandı · $(grep -o 'toplam [0-9.]*' "kanit/b6/uretici-$ET.log")"
docker compose exec -T araclar python -X utf8 is/olcum/b3_enjeksiyon_analiz.py "$ET" > /dev/null
cp "kanit/b3/enjeksiyon-sonuc-$ET.txt" "kanit/b6/a1-sonuc-$ET.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b6/akis-bosluk-$ET.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_a2_analiz.py --etiket "$ET" --yok-say sensor-001 > "kanit/b6/a2-sonuc-$ET.txt"
echo "[$ET] analiz bitti (A2 T=$TRG s, E=$ESIK s) → kanit/b6/a1-sonuc-$ET.txt, a2-sonuc-$ET.txt, $ET-bellek.csv"
