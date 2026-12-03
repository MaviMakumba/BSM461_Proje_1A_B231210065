#!/usr/bin/env bash
# B7 / K-14 — A2 (susan sensör) canlı akışta kill -9 → <kapali> s kapalı → AYNI checkpoint + AYNI tablo ile yeniden başlatma.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b7_a2_deneyi.sh <etiket> [sure_s=600] [oldurme_s=240] [kapali_s=30]
# Sorular: (1) geri okunan hafıza (akis_iot_a2, 30 s'de bir yazılıyor) öldürme anından kaç s geride? (2) yeniden hazır olma süresi?
#          (3) yeniden başlayınca yanlış alarm ya da aynı susma için İKİNCİ alarm çıkıyor mu? (sensor-001 baştan susuyor: --yok-say)
#          (4) kesinti boyunca biriken Kafka verisi tek yığında işlenir → o arada başlayıp biten susma görülür mü?
# Ayar: K-10b (yoklama 1 s, eşik 3 s), K-11a (tablo 30 s'de bir, arka planda). Üretici --hiz 2000, kesintide de yazmaya devam eder.
# Analiz: b4_akis_bosluk.py (Kafka'daki gerçek susmalar) + b4_a2_analiz.py (alarm ↔ gerçek susma) + günlükten geri okuma / hazır olma.
set -u
cd "$(dirname "$0")/../.."
ET=$1; SURE=${2:-600}; OLDUR=${3:-240}; KAPALI=${4:-30}
export MSYS_NO_PATHCONV=1
mkdir -p kanit/b7
LOG="kanit/b7/$ET-deney.log"; ALOG="kanit/b7/a2-$ET.log"; HZ="kanit/b7/.hazir-$ET"; DUR="kanit/b7/.dur-$ET"
TABLO="s3a://tablolar/_b7_a2_$ET"; CHK="s3a://islenmis/_checkpoint/_b7/$ET-a2"
not() { echo "[$ET] $(date -u +%H:%M:%S) $*" | tee -a "$LOG"; }
rm -f "$HZ" "$DUR" "$ALOG"
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "_b7_a2_$ET/" > /dev/null
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil islenmis "_checkpoint/_b7/$ET-a2/" > /dev/null

baslat() {
  rm -f "$HZ"
  echo "↻ başlatma t=$(date +%s.%N | cut -c1-14)" >> "$ALOG"
  docker compose exec -T spark spark-submit is/akis/a2_susan.py --mod tablo --trigger 1 --esik-s 3 --yok-say sensor-001 --sink merge \
    --tablo "$TABLO" --checkpoint "$CHK" --tablo-aralik 30 --alarm-kayit kanit/b4/a2-alarmlar.csv --etiket "$ET" \
    --sure 7200 --hazir-dosyasi "$HZ" --dur-dosyasi "$DUR" >> "$ALOG" 2>&1 &
  AP=$!
  local t0; t0=$(date +%s.%N)
  until [ -f "$HZ" ]; do kill -0 "$AP" 2>/dev/null || { not "A2 hazır olmadan kapandı"; exit 1; }; sleep 0.2; done
  not "A2 hazır · başlatmadan $(awk -v a="$(date +%s.%N)" -v b="$t0" 'BEGIN{printf "%.1f", a-b}') s"
}

baslat
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure "$SURE" \
  > "kanit/b7/uretici-$ET.log" 2>&1 &
UP=$!
not "üretici başladı ($SURE s) · öldürme +$OLDUR s · kapalı $KAPALI s"
sleep "$OLDUR"
not "☠ kill -9 t=$(date +%s.%N | cut -c1-14)"   # A2 günlüğüne değil: Windows'ta docker exec aynı dosyada bash'in satırını eziyor (k14a)
docker compose exec -T spark bash -c 'for p in /proc/[0-9]*; do
    if tr "\0" " " < $p/cmdline 2>/dev/null | grep -q "a2_susa[n].py"; then kill -9 ${p#/proc/} 2>/dev/null; fi; done'
wait "$AP" 2>/dev/null
not "A2 öldürüldü (kill -9)"
sleep "$KAPALI"
baslat
wait "$UP"
not "üretici bitti · $(grep -o 'toplam [0-9.]*' "kanit/b7/uretici-$ET.log")"
sleep 10
touch "$DUR"; wait "$AP" 2>/dev/null; rm -f "$HZ" "$DUR"
docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b7/akis-bosluk-$ET.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_a2_analiz.py --etiket "$ET" --yok-say sensor-001 > "kanit/b7/a2-sonuc-$ET.txt"
not "analiz bitti → kanit/b7/a2-sonuc-$ET.txt"
