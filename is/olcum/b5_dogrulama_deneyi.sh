#!/usr/bin/env bash
# B5 / K-11a doğrulama — HIZLI YOL / KAYIT YOLU tasarımı: A1 ve A2 AYNI ANDA, tablolara yazarken uyarılar hâlâ 5 s içinde mi?
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b5_dogrulama_deneyi.sh <etiket> [konumlar=5,300] [atak_sure=30]
# Sıra: konu sıfırlanır → deney tabloları (_dog_a1/_dog_a2_<etiket>) silinir → A1 (sink merge) + A2 (sink merge, sensor-001 girişte
#       atılır = "hiç göndermeyen") açılır → ikisi hazır olunca üretici --hiz 2000 + B3'teki enjeksiyon (aynı araç) → son ataktan
#       60 s sonra dur dosyası → işler temiz kapanır (yığın süreleri + A2 son tablo yazması) → analizler:
#   A1 tespit süresi / yanlış alarm : is/olcum/b3_enjeksiyon_analiz.py (B3 ile aynı ölçüt)
#   A2 susma tespiti               : is/olcum/b4_akis_bosluk.py + b4_a2_analiz.py (B4 ile aynı ölçüt)
#   yığın / yazma süreleri         : kanit/b5/k11a-yiginlar.csv (etiket = <etiket>) → b5_k11a_analiz.py
#   bellek                         : docker stats 10 s'de bir → kanit/b5/<etiket>-bellek.csv
set -u
cd "$(dirname "$0")/../.."
ET=$1; KONUM=${2:-5,300}; ASURE=${3:-30}
H1="kanit/b5/.hazir-$ET-a1"; H2="kanit/b5/.hazir-$ET-a2"; DUR="kanit/b5/.dur-$ET"
rm -f "$H1" "$H2" "$DUR"
export MSYS_NO_PATHCONV=1
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
for t in "_dog_a1_$ET/" "_dog_a2_$ET/"; do docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "$t"; done
( echo "zaman,konteyner,bellek,cpu"; while [ ! -f "$DUR" ]; do
    docker stats --no-stream --format "{{.Name}},{{.MemUsage}},{{.CPUPerc}}" | sed "s/^/$(date -u +%H:%M:%S),/"; sleep 10; done
) > "kanit/b5/$ET-bellek.csv" 2>/dev/null &
BP=$!
docker compose exec -T spark spark-submit is/akis/a1_anomali.py --mod oran --trigger 2 --etiket "$ET" --sink merge \
  --tablo "s3a://tablolar/_dog_a1_$ET" --checkpoint gecici --tablo-trigger 30 \
  --uyari-kayit kanit/b3/enjeksiyon-uyarilar.csv --ilerleme-kayit kanit/b5/k11a-yiginlar.csv \
  --sure 7200 --hazir-dosyasi "$H1" --dur-dosyasi "$DUR" > "kanit/b5/a1-$ET.log" 2>&1 &
P1=$!
docker compose exec -T spark spark-submit is/akis/a2_susan.py --mod tablo --trigger 2 --esik-s 4 --yok-say sensor-001 --sink merge \
  --tablo "s3a://tablolar/_dog_a2_$ET" --checkpoint gecici --tablo-aralik 30 \
  --alarm-kayit kanit/b4/a2-alarmlar.csv --ilerleme-kayit kanit/b5/k11a-yiginlar.csv \
  --etiket "$ET" --sure 7200 --hazir-dosyasi "$H2" --dur-dosyasi "$DUR" > "kanit/b5/a2-$ET.log" 2>&1 &
P2=$!
until [ -f "$H1" ] && [ -f "$H2" ]; do sleep 1; done
SIMDI=$(date +%s)
ILK=$(( (SIMDI + 120 + 599) / 600 * 600 ))
N=$(echo "$KONUM" | tr ',' '\n' | wc -l); SONK=$(echo "$KONUM" | tr ',' '\n' | tail -1)
BITIS=$(( ILK + (N - 1) * 600 + SONK + ${ASURE%.*} + 60 ))
echo "[$ET] A1 + A2 hazır · ilk atak penceresi $(date -u -d @$ILK +%H:%M) UTC · bitiş $(date -u -d @$BITIS +%H:%M:%S) UTC"
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure $(( BITIS - SIMDI )) \
  > "kanit/b5/uretici-$ET.log" 2>&1 &
UP=$!
docker compose exec -T araclar python -X utf8 is/olcum/b3_ariza_enjeksiyonu.py --ilk-pencere "$ILK" --konumlar "$KONUM" \
  --atak-sure "$ASURE" --etiket "$ET" 2>&1 | tee "kanit/b5/enjeksiyon-$ET.log"
wait "$UP"
sleep 10                              # son yığınlar işlensin
touch "$DUR"
wait "$P1" "$P2" 2>/dev/null
wait "$BP" 2>/dev/null
rm -f "$H1" "$H2" "$DUR"
echo "[$ET] işler kapandı · $(grep -o 'toplam [0-9.]*' "kanit/b5/uretici-$ET.log")"
docker compose exec -T araclar python -X utf8 is/olcum/b3_enjeksiyon_analiz.py "$ET" > /dev/null
cp "kanit/b3/enjeksiyon-sonuc-$ET.txt" "kanit/b5/a1-sonuc-$ET.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b5/akis-bosluk-$ET.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_a2_analiz.py --etiket "$ET" --yok-say sensor-001 > "kanit/b5/a2-sonuc-$ET.txt"
for t in "_dog_a1_$ET/" "_dog_a2_$ET/"; do
  docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py say tablolar "$t" "$ET $t" | tee -a kanit/b5/k11a-dosyalar.txt
done
docker compose exec -T araclar python -X utf8 is/olcum/b5_k11a_analiz.py > /dev/null
echo "[$ET] analiz bitti → kanit/b5/a1-sonuc-$ET.txt, a2-sonuc-$ET.txt, k11a-sonuc.txt, $ET-bellek.csv"
