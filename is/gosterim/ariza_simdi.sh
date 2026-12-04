#!/usr/bin/env bash
# B9 — Canlı gösterim: 10 sensöre (sensor-050…059) ŞİMDİ 30 s'lik arıza atağı bas (K-09d aracı; atağın şekli toplu veriden ölçüldü).
# Kullanım (Git Bash, repo kökünde; üretici + A1 çalışırken):  bash is/gosterim/ariza_simdi.sh [atak_sure=30]
# A1 terminalinde ~3 s içinde "⚠ … normal dışı" satırları görünür (enj2: 40/40, en çok 3,67 s).
set -eu
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
SIMDI=$(date +%s); BAS=$(( SIMDI + 3 ))
PENCERE=$(( BAS / 600 * 600 )); KONUM=$(( BAS - PENCERE ))
mkdir -p kanit/b9
echo "atak: sensor-050…059 · $(date -u -d @$BAS +%H:%M:%S) UTC'de başlıyor · ${1:-30} s"
docker compose exec -T araclar python -X utf8 is/olcum/b3_ariza_enjeksiyonu.py --ilk-pencere "$PENCERE" --konumlar "$KONUM" \
  --atak-sure "${1:-30}" --kayit kanit/b9/gosterim-ataklar.csv --etiket "gosterim-$(date +%H%M)"
