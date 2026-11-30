#!/usr/bin/env bash
# B4 / K-10 — A2 iki yöntem (tablo ↔ durum) aynı işte, aynı canlı veride yan yana.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b4_a2_yaris.sh <etiket> [sure_s=1200] [esik_s=4] [yok_say=sensor-001]
# Sıra: konu sıfırlanır (K-04) → A2 --mod ikisi açılır → hazır olunca üretici --hiz 2000 <sure> s → A2 durdurulur
#       → Kafka verisi b4_akis_bosluk.py ile okunur (gerçek susmalar) → b4_a2_analiz.py alarmları gerçek susmalarla eşler.
# Not: Spark konteynerinde pandas + pyarrow gerekir (durum yöntemi; kitte yok → B4'te geçici kuruldu).
set -u
cd "$(dirname "$0")/../.."
ET=$1; SURE=${2:-1200}; ESIK=${3:-4}; YOK=${4:-sensor-001}
HZ="kanit/b4/.hazir-$ET"; AK="kanit/b4/a2-alarmlar.csv"
rm -f "$HZ"
export MSYS_NO_PATHCONV=1
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
docker compose exec -T spark spark-submit is/akis/a2_susan.py --mod ikisi --trigger 2 --esik-s "$ESIK" --yok-say "$YOK" --sink yok --checkpoint gecici \
  --etiket "$ET" --alarm-kayit "$AK" --sure 7200 --hazir-dosyasi "$HZ" > "kanit/b4/a2-$ET.log" 2>&1 &
SP=$!
until [ -f "$HZ" ]; do sleep 1; done
echo "[$ET] iş hazır $(date -u +%H:%M:%S) UTC · üretici $SURE s"
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure "$SURE" \
  > "kanit/b4/uretici-$ET.log" 2>&1
sleep 10   # son yığınlar işlensin
docker compose exec -T spark bash -c "pkill -f 'a2_susan.py.*--etiket $ET' || true"
wait "$SP" 2>/dev/null
rm -f "$HZ"
docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b4/akis-bosluk-$ET.txt"
echo "[$ET] bitti · $(grep -o 'toplam [0-9.]*' "kanit/b4/uretici-$ET.log") · alarm satırı: $(grep -c "^$ET," "$AK" 2>/dev/null || echo 0)"
