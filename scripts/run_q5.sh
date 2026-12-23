#!/bin/bash
# Query 5: τρεις διαμορφώσεις με συνολικά 4 cores και 8 GB μνήμης executors: 1x4c x 8g, 2x2c x 4g, 4x1c x 2g (driver 1 GB).
# Κάθε επανάληψη = νέα εφαρμογή. rep=0 προθέρμανση (δεν μετράει). Σε κάθε rep οι τρεις διαμορφώσεις τρέχουν εναλλάξ.
# Πριν από κάθε εκτέλεση ελέγχεται ότι οι 2 workers είναι ζωντανοί (αλλιώς σταματάει).
MASTER=spark://192.168.2.10:7077
CODE=~/advdb/code/17_q5.py
RES=~/advdb/results
mkdir -p $RES
need2() {
  n=$(curl -s http://192.168.2.10:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])')
  if [ "$n" != "2" ]; then echo "ABORT: aliveworkers=$n (πρέπει 2)"; exit 1; fi
}
run() {  # tag executor-cores executor-memory rep
  need2
  echo "=== q5 $1 rep=$4 $(date +%T) ==="
  spark-submit --master $MASTER --driver-memory 1g --executor-cores $2 --executor-memory $3 --total-executor-cores 4 \
    $CODE run $4 $1 > $RES/q5_run_$1_$4.log 2>&1
  grep -E "TIMING" $RES/q5_run_$1_$4.log | head -2
  sleep 5
}
for r in 0 1 2 3; do
  run 1x4c8g 4 8g $r
  run 2x2c4g 2 4g $r
  run 4x1c2g 1 2g $r
done
echo ALL_DONE
