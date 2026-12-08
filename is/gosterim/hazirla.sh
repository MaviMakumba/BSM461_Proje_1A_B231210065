#!/usr/bin/env bash
# B9 — Canlı gösterimden ÖNCE (sunumdan ~10 dk önce) bir kez çalıştır: kit ayakta mı, konu temiz mi, K-18 ayarı yerinde mi?
# Kullanım: bash is/gosterim/hazirla.sh   → ardından üç terminalde A1, A2 ve üretici (komutlar README.md ve is/gosterim/KAYIT-REHBERI.md'de).
set -u
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
docker compose up -d
for s in kafka s3 spark araclar; do
  printf '%-8s %s\n' "$s" "$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q $s)" 2>/dev/null || echo '?')"
done
docker compose exec -T spark grep -q "marker.retention keep" /opt/spark/conf/spark-defaults.conf \
  && echo "K-18 ayarı yerinde" || echo "!! K-18 ayarı YOK: A1 yığınları 12 s sürebilir (README)"
docker compose exec -T araclar python is/akis/konu_hazirla.py --sil-checkpoint      # konu CreateTime'a döner, checkpoint + A2 hafızası sıfır
