#!/usr/bin/env bash
# B8 / K-17 — Kafka kesintisi (Z11): üretici + A1 + A2 canlı çalışırken `docker compose stop kafka` → <kesinti> s → `start`.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b8_kesinti_deneyi.sh <etiket> <kesinti_s> [üretici ek seçenekleri, ör. --acks 0]
#   Ortam: SURE (üretici, s; varsayılan 300) · DURDUR_S (üretici başladıktan kaç s sonra Kafka durur; varsayılan 120)
# Sorular: (1) Üretici ne yaptı: bekletti mi, çöktü mü (Queue full), kaç ölçüm kayboldu? (2) A1/A2 Kafka yokken çöktü mü, beklediler mi?
#          Kafka dönünce ilk veri kaç s sonra işlendi? (3) A2 kesintiyi "200 sensör sustu" diye mi gördü (toplu yanlış alarm)? Ağ kopması
#          (boşluk sonradan dolar) ↔ gerçek susma (K-10 Z11 satırı). (4) Kuyrukta bekleyip geç gelen ölçümler watermark'a (2,5 dk) takıldı mı?
# Ölçüm düzeni (Eren, 4 Ara): kesinti 20 s (üreticinin yerel kuyruğuna sığar) ve 90 s (taşar; ~50 s'de dolması bekleniyor); --acks 0 ile 20 s
#   (K-07'nin B8'e bıraktığı karşılaştırma). Önce kitin üreticisiyle (düzeltmesiz), sonra düzeltilmiş üreticiyle aynı koşular.
# Konu --zaman-tipi LogAppendTime ile kurulur → Kafka zaman damgası = gerçek varış (A1'in gecikme ölçümü de bunu kullanır).
# A1/A2 deney checkpoint'iyle ve --sink yok ile koşar (gerçek tablolara dokunmaz).
set -u
cd "$(dirname "$0")/../.."
ET=$1; KES=$2; shift 2; UEK=("$@")
SURE=${SURE:-300}; DURDUR_S=${DURDUR_S:-120}
export MSYS_NO_PATHCONV=1
mkdir -p kanit/b8
LOG="kanit/b8/$ET-deney.log"; A1LOG="kanit/b8/a1-$ET.log"; A2LOG="kanit/b8/a2-$ET.log"; ULOG="kanit/b8/uretici-$ET.log"
H1="kanit/b8/.hazir-a1-$ET"; H2="kanit/b8/.hazir-a2-$ET"; DUR="kanit/b8/.dur-$ET"
CHK="_checkpoint/_b8/$ET"
not() { echo "[$ET] $(date -u +%H:%M:%S) $*" | tee -a "$LOG"; }
an() { date +%s.%N | cut -c1-14; }
# süreç canlı olsa da Spark sorgusu düşmüş olabilir (k17c: deney kipinde sürücü --sure dolana kadar bekliyor) → günlüğe de bak
durum() { local p=$1 g=$2; kill -0 "$p" 2>/dev/null || { echo ÖLDÜ; return; }; local s; s=$(grep -h "terminated with error\|↻ sorgu yeniden" "$g" | tail -1)
  case "$s" in *terminated*) echo "SORGU DÜŞTÜ";; *↻*) echo "canlı (sorgu yeniden başladı)";; *) echo canlı;; esac; }
saglik() { docker inspect -f '{{.State.Health.Status}}' bsm461-kafka 2>/dev/null; }
rm -f "$H1" "$H2" "$DUR" "$A1LOG" "$A2LOG" "$ULOG"
for f in kanit/b8/hat-$ET.csv kanit/b8/a1-ilerleme-$ET.csv kanit/b8/a2-ilerleme-$ET.csv kanit/b8/a1-uyari-$ET.csv; do rm -f "$f"; done

not "kesinti $KES s · üretici $SURE s · durdurma +$DURDUR_S s · ek: ${UEK[*]:-yok}"
docker compose exec -T araclar python is/akis/konu_hazirla.py --zaman-tipi LogAppendTime | tee -a "$LOG"
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil islenmis "$CHK/" > /dev/null

docker compose exec -T spark spark-submit is/akis/a1_anomali.py --sink yok --checkpoint "s3a://islenmis/$CHK/a1" --etiket "$ET" \
  --uyari-kayit "kanit/b8/a1-uyari-$ET.csv" --ilerleme-kayit "kanit/b8/a1-ilerleme-$ET.csv" \
  --sure 7200 --hazir-dosyasi "$H1" --dur-dosyasi "$DUR" > "$A1LOG" 2>&1 &
P1=$!
docker compose exec -T spark spark-submit is/akis/a2_susan.py --mod tablo --sink yok --checkpoint "s3a://islenmis/$CHK/a2" \
  --yok-say sensor-001 --alarm-kayit kanit/b4/a2-alarmlar.csv --etiket "$ET" --hat-kayit "kanit/b8/hat-$ET.csv" --ilerleme-kayit "kanit/b8/a2-ilerleme-$ET.csv" \
  --sure 7200 --hazir-dosyasi "$H2" --dur-dosyasi "$DUR" > "$A2LOG" 2>&1 &
P2=$!
until [ -f "$H1" ] && [ -f "$H2" ]; do
  kill -0 $P1 2>/dev/null && kill -0 $P2 2>/dev/null || { not "A1 ya da A2 hazır olmadan kapandı"; exit 1; }; sleep 0.5
done
not "A1 + A2 hazır"

T_U=$(an)
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure "$SURE" "${UEK[@]}" \
  > "$ULOG" 2>&1 &
UP=$!
not "üretici başladı t=$T_U"
sleep "$DURDUR_S"

T_D=$(an); not "⏹ kafka stop t=$T_D"
docker compose stop kafka > /dev/null 2>&1
not "kafka durdu (stop komutu $(awk -v a="$(an)" -v b="$T_D" 'BEGIN{printf "%.1f", a-b}') s sürdü)"
# kesinti boyunca: üretici / A1 / A2 yaşıyor mu? (saniyede bir; durum değişince yaz)
onceki=""
T_BIT=$(awk -v b="$T_D" -v k="$KES" 'BEGIN{printf "%.3f", b+k}')
while awk -v a="$(an)" -v b="$T_BIT" 'BEGIN{exit !(a<b)}'; do
  d="üretici $(kill -0 $UP 2>/dev/null && echo canlı || echo ÖLDÜ) · A1 $(durum $P1 "$A1LOG") · A2 $(durum $P2 "$A2LOG")"
  [ "$d" != "$onceki" ] && not "  $d"; onceki=$d; sleep 1
done

T_S=$(an); not "▶ kafka start t=$T_S"
docker compose start kafka > /dev/null 2>&1
until [ "$(saglik)" = healthy ]; do sleep 0.5; done
T_H=$(an); not "kafka healthy t=$T_H (start'tan $(awk -v a="$T_H" -v b="$T_S" 'BEGIN{printf "%.1f", a-b}') s · stop'tan $(awk -v a="$T_H" -v b="$T_D" 'BEGIN{printf "%.1f", a-b}') s)"

# üretici bitene kadar durum izle
while kill -0 $UP 2>/dev/null; do
  d="A1 $(durum $P1 "$A1LOG") · A2 $(durum $P2 "$A2LOG")"
  [ "$d" != "$onceki" ] && not "  $d"; onceki=$d; sleep 1
done
wait $UP; UK=$?
not "üretici bitti · çıkış kodu $UK · $(grep -o 'toplam [0-9.]*' "$ULOG" || echo 'toplam satırı YOK') · son ilerleme: $(grep 'olay gönderildi' "$ULOG" | tail -1)"
grep -n "Error\|Traceback\|Queue full\|teslim\|kuyruk" "$ULOG" | head -8 | sed 's/^/    /' | tee -a "$LOG"
sleep 20
touch "$DUR"; wait $P1 2>/dev/null; wait $P2 2>/dev/null; rm -f "$H1" "$H2" "$DUR"
for g in "$A1LOG" "$A2LOG"; do grep -h "⛔\|↻\|✅\|yeniden başlatılamadı" "$g" | sed "s|^|    $(basename "$g"): |" | tee -a "$LOG"; done
not "A1/A2 kapandı · A1 hata satırı $(grep -c 'Exception\|ERROR' "$A1LOG") · A2 hata satırı $(grep -c 'Exception\|ERROR' "$A2LOG")"

docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b8/akis-bosluk-$ET.txt"
UT=$(grep -o 'toplam [0-9.]*' "$ULOG" | tr -dc '0-9'); UT_EK=(); [ -n "$UT" ] && UT_EK=(--uretici-toplam "$UT")
docker compose exec -T araclar python -X utf8 is/olcum/b8_kesinti_analiz.py --etiket "$ET" --durdur "$T_D" --hazir "$T_H" "${UT_EK[@]}" \
  > "kanit/b8/kesinti-$ET.txt"
docker compose exec -T araclar python -X utf8 is/olcum/b4_a2_analiz.py --etiket "$ET" --yok-say sensor-001 > "kanit/b8/a2-sonuc-$ET.txt"
not "analiz bitti → kanit/b8/kesinti-$ET.txt · a2-sonuc-$ET.txt"
