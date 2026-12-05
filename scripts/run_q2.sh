#!/bin/bash
# Query 2: 4 executors x (1 core, 2 GB), driver 2 GB. Κάθε επανάληψη = νέα εφαρμογή, χωρίς cache.
OPTS="--master spark://192.168.2.25:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
CODE=~/advdb/code/11_q2.py
mkdir -p ~/advdb/results
for r in 1 2 3; do
  for api in df sql; do
    echo "=== q2 api=$api rep=$r $(date +%T) ==="
    spark-submit $OPTS $CODE $api $r > ~/advdb/results/q2_run_${api}_$r.log 2>&1
    grep -E "TIMING|Error|Exception" ~/advdb/results/q2_run_${api}_$r.log | head -3
  done
done
echo ALL_DONE
