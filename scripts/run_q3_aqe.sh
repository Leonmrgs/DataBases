#!/bin/bash
# Query 3: η καλύτερη στρατηγική με AQE ενεργό και ανενεργό. Χρήση: run_q3_aqe.sh <api> <strategy>
MASTER_IP=192.168.2.10
OPTS="--master spark://$MASTER_IP:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
CODE=~/advdb/code/13_q3.py
api=${1:-df}; s=${2:-default}
mkdir -p ~/advdb/results
workers() { curl -s http://$MASTER_IP:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null; }
need2() {
  n=$(workers)
  echo "    [workers alive: ${n:-?} @ $(date +%T)]"
  if [ "$n" != "2" ]; then echo "ABORT: χρειάζονται 2 workers, βρέθηκαν ${n:-?}"; exit 1; fi
}
for r in 1 2 3; do
  for aqe in true false; do
    tag=on; [ "$aqe" = false ] && tag=off
    need2
    echo "=== q3 api=$api strategy=$s aqe=$tag rep=$r $(date +%T) ==="
    spark-submit $OPTS --conf spark.sql.adaptive.enabled=$aqe $CODE $api $s $r > ~/advdb/results/q3_run_${api}_${s}_aqe${tag}_$r.log 2>&1
    grep -E "TIMING" ~/advdb/results/q3_run_${api}_${s}_aqe${tag}_$r.log | head -2
    need2
  done
done
echo ALL_DONE
