#!/usr/bin/env bash
# B5 / K-11a — A1'in Delta'ya yazma biçimi (yok / append / merge) yığın süresini ve S3'teki dosya sayısını nasıl etkiliyor?
# Kullanım (Git Bash, repo kökünde):  bash is/olcum/b5_k11a_deneyi.sh <etiket> <yok|append|merge> [sure_s=600]
# Sıra: konu sıfırlanır → deney tablosu (s3a://tablolar/_k11a_<etiket>) silinir → A1 (oran, trigger 2 s, geçici checkpoint)
#       açılır → hazır olunca üretici --hiz 2000 <sure> s → A1 30 s daha çalışıp kendini durdurur ve yığın sürelerini yazar.
# Çıktı: kanit/b5/k11a-yiginlar.csv (yığın başına toplam/addBatch ms, Delta yazma s), kanit/b5/k11a-dosyalar.txt,
#        kanit/b5/k11a-uyarilar.csv, kanit/b5/a1-<etiket>.log, kanit/b5/uretici-<etiket>.log
set -u
cd "$(dirname "$0")/../.."
ET=$1; SINK=$2; SURE=${3:-600}
HZ="kanit/b5/.hazir-$ET"
rm -f "$HZ"
export MSYS_NO_PATHCONV=1
docker compose exec -T araclar python is/akis/konu_hazirla.py > /dev/null
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py sil tablolar "_k11a_$ET/"
docker compose exec -T spark spark-submit is/akis/a1_anomali.py --mod oran --trigger 2 --etiket "$ET" \
  --sink "$SINK" --tablo "s3a://tablolar/_k11a_$ET" --checkpoint gecici \
  --ilerleme-kayit kanit/b5/k11a-yiginlar.csv --uyari-kayit kanit/b5/k11a-uyarilar.csv \
  --sure $((SURE + 30)) --hazir-dosyasi "$HZ" > "kanit/b5/a1-$ET.log" 2>&1 &
SP=$!
until [ -f "$HZ" ]; do sleep 1; done
echo "[$ET] A1 hazır (sink=$SINK) · üretici $SURE s başlıyor $(date -u +%H:%M:%S) UTC"
docker compose exec -T araclar python araclar/uretici.py --grup B231210065 --sablon iot --hiz 2000 --sure "$SURE" \
  > "kanit/b5/uretici-$ET.log" 2>&1
wait "$SP"
rm -f "$HZ"
docker compose exec -T araclar python -X utf8 is/olcum/b5_s3_klasor.py say tablolar "_k11a_$ET/" "$ET ($SINK)" \
  | tee -a kanit/b5/k11a-dosyalar.txt
echo "[$ET] bitti · $(grep -o 'toplam [0-9.]*' "kanit/b5/uretici-$ET.log") · yığın satırı: $(grep -c "^$ET," kanit/b5/k11a-yiginlar.csv)"
