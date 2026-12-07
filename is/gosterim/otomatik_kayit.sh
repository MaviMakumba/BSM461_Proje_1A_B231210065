#!/usr/bin/env bash
# B9 — Canlı gösterimin OTOMATİK ekran kaydı (7 Ara). Dört Windows Terminal bölmesinde çalışır; başlatıcı: is/gosterim/kayit_baslat.sh
#   a1 | a2      : hazırlık bitince Spark işini başlatır, çıktıyı tam günlüğe yazar; kayıt anında ekranı temizleyip günlüğü izler
#   uretici      : A1 ve A2 "HAZIR" olunca üreticiyi başlatır (--hiz 2000)
#   sahne        : hazirla.sh → ısınma → 10 dk kuralı → ffmpeg kaydı → arıza → Kafka durdur/başlat → üretici teslim raporu → kayıt biter
#   deneme       : yalnız yerleşimi denemek için örnek satırlar basar
# Ekranda Spark'ın WARN satırları süzülür; tam günlükler kanit/b9/kayit-*.log.
set -u
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
K=kanit/b9/.kayit                     # eşzamanlama dosyaları (git dışı)
mkdir -p "$K"
ISINMA_S=${ISINMA_S:-150}
FFMPEG=${FFMPEG:-ffmpeg}

bekle_dosya() { while [ ! -f "$1" ]; do sleep 0.5; done; }
say() { grep -c "$2" "$1" 2>/dev/null || true; }
bekle_satir() {  # $1 dosya, $2 metin, $3 zaman aşımı (s), $4 önceki sayı (yalnız YENİ satır sayılır)
  local son=$(( $(date +%s) + $3 ))
  until [ "$(say "$1" "$2")" -gt "${4:-0}" ]; do [ "$(date +%s)" -ge "$son" ] && return 1; sleep 0.3; done
}
baslik() { printf '\033[1;36m%s\033[0m\n\n' "$1"; }
# Bölme ASLA kendiliğinden kapanmaz: 7 Ara'da dört bölme aynı anda kapanırken Windows Terminal çöktü (Windows.UI.Xaml.dll,
# 0xc000027b) ve aynı süreçteki bütün pencereleri götürdü. Pencereyi kayıttan sonra kullanıcı kapatır.
tut() { while :; do sleep 3600; done; }
izle() {  # kayıt başlayınca ekranı temizle, günlüğün yeni satırlarını süzerek göster
  bekle_dosya "$K/basla"; clear; baslik "$2"
  local n m; n=$(wc -l < "$1")
  while [ ! -f "$K/video-hazir" ]; do      # tail -F yerine yoklama: kayıt bitince döngü biter
    m=$(wc -l < "$1")
    if [ "$m" -gt "$n" ]; then             # Spark/Kafka istemcisinin WARN/ERROR satırları ve yığın izleri ekrana basılmaz (tam günlükte durur)
      sed -n "$(( n + 1 )),${m}p" "$1" | grep -v -e " WARN " -e " ERROR " -e "^Picked up JAVA_TOOL_OPTIONS" -e "^[[:space:]]*$" -e "^Scaling row group sizes" \
        -e "^[[:space:]]*at " -e "^[[:space:]]*\.\.\. [0-9]* more" -e "^Caused by:"; n=$m
    fi
    sleep 0.3
  done
  wait                                     # sahne A1/A2'yi kapatır → docker exec biter
}
yaz() {  # komutu elle yazılıyormuş gibi göster
  printf '\033[1;32m$\033[0m '; local i; for (( i=0; i<${#1}; i++ )); do printf '%s' "${1:i:1}"; sleep 0.04; done; printf '\n'
}

case "${1:-}" in
a1)
  baslik "A1 · normal dışı sensör (hazırlık)"; bekle_dosya "$K/hazirlandi"
  docker compose exec -T -e PYTHONUNBUFFERED=1 spark spark-submit is/akis/a1_anomali.py --yazma-isareti yok \
    --uyari-kayit kanit/b9/gosterim-uyari.csv --hazir-dosyasi kanit/b9/.kayit/a1-hazir > kanit/b9/kayit-a1.log 2>&1 &
  izle kanit/b9/kayit-a1.log "A1 · normal dışı sensör  (Spark, 2 s'lik yığınlar)" ;;
a2)
  baslik "A2 · susan sensör (hazırlık)"; bekle_dosya "$K/hazirlandi"
  docker compose exec -T -e PYTHONUNBUFFERED=1 spark spark-submit is/akis/a2_susan.py \
    --hazir-dosyasi kanit/b9/.kayit/a2-hazir > kanit/b9/kayit-a2.log 2>&1 &
  izle kanit/b9/kayit-a2.log "A2 · susan sensör / veri hattı  (Spark, 1 s'lik yığınlar)" ;;
uretici)
  baslik "Üretici (hazırlık)"; bekle_dosya "$K/a1-hazir"; bekle_dosya "$K/a2-hazir"
  docker compose exec -T -e PYTHONUNBUFFERED=1 araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 \
    > kanit/b9/kayit-uretici.log 2>&1 &
  izle kanit/b9/kayit-uretici.log "Üretici · 200 sensör → Kafka 'sensorler', saniyede 2.000 ölçüm" ;;
sahne)
  baslik "Hazırlık (kayıt başlamadı)"
  bash is/gosterim/hazirla.sh; touch "$K/hazirlandi"
  echo "A1/A2 HAZIR bekleniyor…"; bekle_dosya "$K/a1-hazir"; bekle_dosya "$K/a2-hazir"
  echo "ısınma ${ISINMA_S} s…"; sleep "$ISINMA_S"
  # 10 dk kuralı: A1 aynı sensöre aynı 10 dk'lık rapor penceresinde bir kez uyarır → önceki atağın penceresindeysek sonrakini bekle
  son=$(tail -n1 kanit/b9/gosterim-ataklar.csv 2>/dev/null | cut -d, -f4)
  if [ -n "$son" ] && [ "$son" != "pencere_bas" ]; then
    son_e=$(date -u -d "$son" +%s); simdi_pen=$(( ($(date +%s) + 5) / 600 * 600 ))
    if [ "$simdi_pen" -le "$son_e" ]; then
      b=$(( son_e + 600 + 5 - $(date +%s) )); echo "10 dk kuralı: $b s bekleniyor"; sleep "$b"
    fi
  fi
  touch "$K/basla"; sleep 1; clear; baslik "Komut terminali"
  # ffmpeg "bitti" işaretinde stdin'den 'q' alıp videoyu düzgün kapatır; -t 360 yalnız üst sınır
  { bekle_dosya "$K/bitti"; printf q; } | "$FFMPEG" -hide_banner -loglevel error -y -f gdigrab -framerate 15 -draw_mouse 0 \
    -i desktop -t 360 -c:v libx264 -preset ultrafast -crf 23 -pix_fmt yuv420p "$K/ham.mp4" > "$K/ffmpeg.log" 2>&1 &
  date +%s.%N > "$K/kayit-bas"; sleep 4
  yaz "bash is/gosterim/ariza_simdi.sh"; bash is/gosterim/ariza_simdi.sh
  sleep 2; n_ses=$(say kanit/b9/kayit-a2.log "veri hattı sessiz"); n_don=$(say kanit/b9/kayit-a2.log "veri hattı döndü")
  yaz "docker compose stop kafka"; docker compose stop kafka
  bekle_satir kanit/b9/kayit-a2.log "veri hattı sessiz" 60 "$n_ses" || echo "(!) 60 s'de 'hat sessiz' gelmedi"
  sleep 1; yaz "docker compose start kafka"; docker compose start kafka
  bekle_satir kanit/b9/kayit-a2.log "veri hattı döndü" 150 "$n_don" || echo "(!) 150 s'de 'döndü' gelmedi"
  sleep 3
  docker compose exec -T araclar python -c "
import os, signal
for p in os.listdir('/proc'):
    if p.isdigit():
        try: c = open(f'/proc/{p}/cmdline', 'rb').read()
        except OSError: continue
        if b'uretici.py' in c and int(p) != os.getpid(): os.kill(int(p), signal.SIGINT)"
  bekle_satir kanit/b9/kayit-uretici.log "teslim:" 40 || true
  sleep 4; date +%s.%N > "$K/kayit-bit"; touch "$K/bitti"; wait     # ffmpeg 'q' ile kapanır; ekrana yazmadan önce
  echo; echo "kayıt bitti · video işleniyor…"
  sure=$(awk -v b="$(cat "$K/kayit-bas")" -v s="$(cat "$K/kayit-bit")" 'BEGIN { printf "%.1f", s - b }')
  "$FFMPEG" -hide_banner -loglevel error -y -i "$K/ham.mp4" -t "$sure" -c copy kanit/b9/.kayit/b9-gosterim-kaydi.mp4 \
    && echo "✓ video: kanit/b9/.kayit/b9-gosterim-kaydi.mp4 (${sure} s)"
  # A1 ve A2'yi kapat (JVM'e SIGTERM); bu sh'nin kendisi de desene uyduğu için atlanır. Bölmeler açık kalır (tut).
  docker compose exec -T spark sh -c 'for p in /proc/[0-9]*; do [ "${p#/proc/}" = "$$" ] && continue; c=$(tr "\0" " " < $p/cmdline 2>/dev/null); case "$c" in */java*a1_anomali.py*|*/java*a2_susan.py*) kill -TERM ${p#/proc/};; esac; done'
  touch "$K/video-hazir"; echo "✓ A1/A2/üretici kapatıldı · bu pencereyi kapatabilirsiniz" ;;
deneme)
  baslik "A1 · normal dışı sensör  (Spark, 2 s'lik yığınlar)"
  for s in 7 8 2 4 9 0 6 3 1 5; do
    echo "⚠ yığın 1103: sensor-05$s normal dışı · pencere 20:33 · oran %40.541 (30/74) · Kafka'dan 1.14 s sonra"; done
  echo "20:38:02 ↻ sorgu yeniden başladı (0) · ilk düşüşten 5.1 s sonra · toplam 3. yeniden başlatma"
  echo "20:38:03 ✅ veri hattı döndü · 93.3 s hiç veri gelmedi (biriken ölçümler bu yığında; sensör susması değil)"
  ;;
*) echo "kullanım: $0 a1|a2|uretici|sahne|deneme"; exit 2 ;;
esac
tut         # bölme açık kalır (yukarıdaki tut açıklaması)
