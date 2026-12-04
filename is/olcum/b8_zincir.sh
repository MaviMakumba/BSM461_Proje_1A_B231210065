#!/usr/bin/env bash
# B8 — Uzun deneyleri sırayla koşturan zincir (4 Ara: iki kez yarıda kaldı → her koşudan önce Docker/Kafka sağlığı denetlenir,
# sorun varsa zincir DURUR ve nedenini yazar; boş/çöp çıktı üretmez). Claude Code'dan bağımsız ayrı bir süreçte başlatılır.
# Kullanım (Git Bash, repo kökünde): bash is/olcum/b8_zincir.sh   → ilerleme kanit/b8/zincir.log
set -u
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
LOG=kanit/b8/zincir.log
not() { echo "$(date -u +%H:%M:%S) $*" | tee -a "$LOG"; }
saglikli() {
  docker info > /dev/null 2>&1 || { not "DUR: Docker yanıt vermiyor"; return 1; }
  [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-kafka 2>/dev/null)" = healthy ] || { not "DUR: Kafka sağlıklı değil"; return 1; }
  [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-s3 2>/dev/null)" = healthy ] || { not "DUR: S3 sağlıklı değil"; return 1; }
  local bos; bos=$(powershell -NoProfile -c "[int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)")
  not "denetim tamam · boş bellek ${bos} MB"
}
not "zincir başladı: k19e (=k19d tam) → k13b → k19f (3 üretici; k19c yerine)"
saglikli || exit 1
A1_EK="--uyari-tekrar yok" bash is/olcum/b8_tepe_deneyi.sh k19e 2 > kanit/b8/k19e-calistir.out 2>&1
not "k19e bitti: $(tail -1 kanit/b8/tepe-k19e-deney.log | cut -c1-120)"
saglikli || exit 1
bash is/olcum/b6_k13_deneyi.sh k13b 900 0.15 "90 seconds,2 minutes,150 seconds" > kanit/b6/k13b-deney.log 2>&1
not "k13b bitti: $(tail -1 kanit/b6/k13b-deney.log | cut -c1-120)"
saglikli || exit 1
bash is/olcum/b8_tepe_deneyi.sh k19f 3 > kanit/b8/k19f-calistir.out 2>&1
not "k19f bitti: $(tail -1 kanit/b8/tepe-k19f-deney.log | cut -c1-120)"
saglikli
not "ZİNCİR BİTTİ"
