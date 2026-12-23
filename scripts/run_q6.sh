#!/bin/bash
# Query 6: χρονομετρήσεις. 4 executors x (1 core, 2 GB), driver 2 GB.
# Επαναλήψεις 0..3 (η 0 είναι warm-up), κάθε εκτέλεση νέα εφαρμογή, παραλλαγές εναλλάξ μέσα σε κάθε επανάληψη.
OPTS="--master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
need2() {
  n=$(curl -s http://192.168.2.10:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])')
  if [ "$n" != "2" ]; then echo "ABORT: aliveworkers=$n (πρέπει 2)"; exit 1; fi
}
for rep in 0 1 2 3; do
  for v in nb_pizza ob_pizza nb_alpha nb_beta; do
    need2
    echo "rep=$rep variant=$v"
    spark-submit $OPTS ~/advdb/code/19_q6.py time $v $rep > ~/advdb/results/q6_run_${v}_${rep}.log 2>&1
    sleep 5
  done
done
echo ALL_DONE
cat ~/advdb/results/q6_timing.csv
