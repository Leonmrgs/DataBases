#!/bin/bash
# Query 1: 4 executors x (1 core, 2 GB), driver 2 GB. Κάθε επανάληψη = νέα εφαρμογή.
# Οι επαναλήψεις είναι εξωτερικός βρόχος, ώστε οι διαμορφώσεις να εναλλάσσονται.
MASTER=spark://192.168.2.25:7077
OPTS="--master $MASTER --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
CODE=~/advdb/code/10_q1.py
mkdir -p ~/advdb/results
for r in 1 2 3; do
  for cfg in "nocache df" "cache df" "fullcache df" "nocache sql" "cache sql"; do
    set -- $cfg
    echo "=== q1 variant=$1 api=$2 rep=$r $(date +%T) ==="
    spark-submit $OPTS $CODE $1 $2 $r > ~/advdb/results/q1_run_$1_$2_$r.log 2>&1
    grep -E "TIMING|Error|Exception" ~/advdb/results/q1_run_$1_$2_$r.log | head -3
  done
done
echo ALL_DONE
