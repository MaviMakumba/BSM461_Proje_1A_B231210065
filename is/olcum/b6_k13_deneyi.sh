#!/usr/bin/env bash
# B6 / K-13 — Watermark süresi: aynı kayıtlı veri, farklı watermark → kaybolan (geç kalıp atılan) ölçüm, durum belleği, yığın süresi.
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b6_k13_deneyi.sh <etiket> [sure_s=900] [gec_orani=0.3] ["W1,W2,..."]
# Sıra: konu sıfırlanır → üretici <sure_s> s boyunca --hiz 2000 --gec-orani <oran> ile Kafka'ya yazar (gecikme 30 s … 2 dk, kart)
#       → Kafka verisi ham CSV'ye dökülür (gerçek geç oranı ve gecikme dağılımı için) → A1 aynı veriyi her W için YENİDEN OYNATIR:
#   sayim : tabloya yazan sorgu, canlıdaki gibi 30 s'lik yığınlarla (60.000 mesaj) → deney tablosu _k13_<etiket>_<W>; ref = 60 dk
#   alarm : uyarı sorgusu, canlıdaki gibi 2 s'lik yığınlarla (4.000 mesaj), tabloya yazmaz
# Ölçüt: kayıp = 1 − sayım(W) / sayım(ref)  ve  Spark'ın kendi sayacı numRowsDroppedByWatermark (kanit/b6/k13-durum.csv).
# Analiz: is/olcum/b6_k13_analiz.py → kanit/b6/k13-sonuc-<etiket>.txt
set -u
cd "$(dirname "$0")/../.."
ET=$1; SURE=${2:-900}; ORAN=${3:-0.3}; WLER=${4:-"30 seconds,1 minute,90 seconds,2 minutes,150 seconds,3 minutes"}
export MSYS_NO_PATHCONV=1
etiketle() { echo "$1" | sed 's/ seconds/s/; s/ minutes\?/dk/; s/ minute/dk/'; }   # 150 seconds → 150s
echo "[$ET] $(date -u +%H:%M:%S) konu sıfırlanıyor · üretici $SURE s · geç oranı $ORAN"
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --gec-orani "$ORAN" --sure "$SURE" \
  > "kanit/b6/uretici-$ET.log" 2>&1
echo "[$ET] $(date -u +%H:%M:%S) kayıt bitti · $(grep -o 'toplam [0-9.]*' "kanit/b6/uretici-$ET.log")"
docker compose exec -T araclar python -X utf8 is/olcum/b4_akis_bosluk.py --etiket "$ET" > "kanit/b6/akis-bosluk-$ET.txt"

oynat() {   # $1 = sorgu, $2 = watermark
  local wt; wt=$(etiketle "$2")
  local ek=(--sink yok)
  if [ "$1" = sayim ]; then
    docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "_k13_${ET}_$wt/" > /dev/null
    ek=(--sink merge --tablo "s3a://tablolar/_k13_${ET}_$wt")
  fi
  local t0; t0=$(date +%s)
  docker compose exec -T spark spark-submit is/akis/a1_anomali.py --mod oran --oynat-hiz 2000 --oynat-sorgu "$1" --watermark "$2" \
    "${ek[@]}" --checkpoint gecici --etiket "$ET-$1-$wt" --durum-kayit kanit/b6/k13-durum.csv \
    > "kanit/b6/a1-$ET-$1-$wt.log" 2>&1
  echo "[$ET] $1 W=$2 bitti · $(( $(date +%s) - t0 )) s"
}
oynat sayim "60 minutes"                         # referans: hiçbir geç ölçüm atılmaz
IFS=',' read -ra WS <<< "$WLER"
for w in "${WS[@]}"; do oynat sayim "$w"; done
for w in "${WS[@]}"; do oynat alarm "$w"; done
docker compose exec -T spark spark-submit is/olcum/b6_k13_analiz.py --etiket "$ET" --watermarklar "60 minutes,$WLER" \
  > "kanit/b6/k13-analiz-$ET.log" 2>&1
echo "[$ET] $(date -u +%H:%M:%S) analiz bitti → kanit/b6/k13-sonuc-$ET.txt"
