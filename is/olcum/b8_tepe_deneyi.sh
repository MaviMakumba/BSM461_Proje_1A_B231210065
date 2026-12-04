#!/usr/bin/env bash
# B8 / K-19 — Tepe yük (Z11): kartın hızı 2.000/s, tepe ×2 = 4.000/s. Hız artınca A1'in 5 s uyarı sınırı ve A2'nin tavanı nerede bozulur?
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b8_tepe_deneyi.sh <etiket> <üretici_sayısı> [konumlar=5,300] [atak_sure=30]
#   Her üretici --hiz 2000 (tek Python süreci ~3.900/s'de tıkanıyor, B2) ve farklı --tohum → 1 = kart, 2 = tepe (×2), 3 = tepenin üstü (×3).
#   Aynı 200 sensörü her üretici ayrı benzetir → sensör başına ölçüm hızı da üretici sayısıyla artar.
# Düzen dog1 / K-10b ile aynı (gerçek işin ayarları): A1 oran kipi, tablo MERGE (deney tablosu) 30 s, uyarı 2 s; A2 T 1 s / E 3 s, MERGE 30 s;
#   checkpoint S3'te (gerçekteki gibi; K-18 sonrası). Arıza enjeksiyonu (b3_ariza_enjeksiyonu.py): her konumda 10 sensör × 30 s atak.
# A1'e ek seçenek: A1_EK="--uyari-tekrar yok" bash is/olcum/b8_tepe_deneyi.sh … (K-19 çözüm denemesi)
# Çıktılar: kanit/b8/tepe-<etiket>-*.{log,txt,csv}; yığın süreleri kanit/b8/tepe-yiginlar.csv; A1 uyarıları kanit/b3/enjeksiyon-uyarilar.csv.
set -u
cd "$(dirname "$0")/../.."
ET=$1; NU=$2; KONUM=${3:-5,300}; ASURE=${4:-30}
export MSYS_NO_PATHCONV=1
mkdir -p kanit/b8
H1="kanit/b8/.hazir-$ET-a1"; H2="kanit/b8/.hazir-$ET-a2"; DUR="kanit/b8/.dur-$ET"; LOG="kanit/b8/tepe-$ET-deney.log"
CHK="_checkpoint/_b8/$ET"
not() { echo "[$ET] $(date -u +%H:%M:%S) $*" | tee -a "$LOG"; }
rm -f "$H1" "$H2" "$DUR"
not "üretici $NU × 2.000/s · ataklar $KONUM × $ASURE s"
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil islenmis "$CHK/" > /dev/null
for t in "_b8_a1_$ET/" "_b8_a2_$ET/"; do docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "$t" > /dev/null; done
( echo "zaman,konteyner,bellek,cpu"; while [ ! -f "$DUR" ]; do
    docker stats --no-stream --format "{{.Name}},{{.MemUsage}},{{.CPUPerc}}" | sed "s/^/$(date -u +%H:%M:%S),/"; sleep 10; done
) > "kanit/b8/tepe-$ET-bellek.csv" 2>/dev/null &
BP=$!
docker compose exec -T spark spark-submit is/akis/a1_anomali.py --mod oran --trigger 2 --etiket "$ET" --sink merge \
  --tablo "s3a://tablolar/_b8_a1_$ET" --checkpoint "s3a://islenmis/$CHK/a1" --tablo-trigger 30 \
  --uyari-kayit kanit/b3/enjeksiyon-uyarilar.csv --ilerleme-kayit kanit/b8/tepe-yiginlar.csv \
  --sure 7200 --hazir-dosyasi "$H1" --dur-dosyasi "$DUR" ${A1_EK:-} > "kanit/b8/tepe-$ET-a1.log" 2>&1 &
P1=$!
docker compose exec -T spark spark-submit is/akis/a2_susan.py --mod tablo --trigger 1 --esik-s 3 --yok-say sensor-001 --sink merge \
  --tablo "s3a://tablolar/_b8_a2_$ET" --checkpoint "s3a://islenmis/$CHK/a2" --tablo-aralik 30 \
  --alarm-kayit kanit/b4/a2-alarmlar.csv --ilerleme-kayit kanit/b8/tepe-yiginlar.csv --hat-kayit "kanit/b8/hat-$ET.csv" \
  --etiket "$ET" --sure 7200 --hazir-dosyasi "$H2" --dur-dosyasi "$DUR" > "kanit/b8/tepe-$ET-a2.log" 2>&1 &
P2=$!
until [ -f "$H1" ] && [ -f "$H2" ]; do
  kill -0 $P1 2>/dev/null && kill -0 $P2 2>/dev/null || { not "A1 ya da A2 hazır olmadan kapandı"; touch "$DUR"; exit 1; }; sleep 1
done
SIMDI=$(date +%s)
ILK=$(( (SIMDI + 120 + 599) / 600 * 600 ))
N=$(echo "$KONUM" | tr ',' '\n' | wc -l); SONK=$(echo "$KONUM" | tr ',' '\n' | tail -1)
BITIS=$(( ILK + (N - 1) * 600 + SONK + ${ASURE%.*} + 60 ))
not "A1 + A2 hazır · ilk atak penceresi $(date -u -d @$ILK +%H:%M) UTC · bitiş $(date -u -d @$BITIS +%H:%M:%S) UTC"
UPS=()
for i in $(seq 1 "$NU"); do
  docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure $(( BITIS - SIMDI )) \
    --tohum $(( 461 + i )) > "kanit/b8/tepe-$ET-uretici-$i.log" 2>&1 &
  UPS+=($!)
done
docker compose exec -T araclar python -X utf8 is/olcum/b3_ariza_enjeksiyonu.py --ilk-pencere "$ILK" --konumlar "$KONUM" \
  --atak-sure "$ASURE" --etiket "$ET" > "kanit/b8/tepe-$ET-enjeksiyon.log" 2>&1
for p in "${UPS[@]}"; do wait "$p"; done
sleep 10
touch "$DUR"
wait "$P1" "$P2" 2>/dev/null; wait "$BP" 2>/dev/null
rm -f "$H1" "$H2" "$DUR"
for i in $(seq 1 "$NU"); do not "üretici $i: $(grep -o 'toplam [0-9.]*' "kanit/b8/tepe-$ET-uretici-$i.log") · $(grep -o 'teslim:.*' "kanit/b8/tepe-$ET-uretici-$i.log" | cut -c1-90)"; done
docker compose exec -T araclar python -X utf8 is/olcum/b3_enjeksiyon_analiz.py "$ET" > /dev/null
cp "kanit/b3/enjeksiyon-sonuc-$ET.txt" "kanit/b8/tepe-$ET-a1-sonuc.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b8/tepe-$ET-akis-bosluk.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_a2_analiz.py --etiket "$ET" --yok-say sensor-001 > "kanit/b8/tepe-$ET-a2-sonuc.txt"
not "analiz bitti → kanit/b8/tepe-$ET-a1-sonuc.txt, tepe-$ET-a2-sonuc.txt, tepe-$ET-bellek.csv"
