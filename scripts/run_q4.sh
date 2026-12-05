#!/bin/bash
# Query 4: χρονομετρήσεις cross (α) και nn (β), 4 executors x (1 core, 2 GB), warm-up + 3 επαναλήψεις εναλλάξ
MASTER_IP=192.168.2.25
OPTS="--master spark://$MASTER_IP:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
CODE=~/advdb/code/15_q4.py
cd ~/advdb && mkdir -p results
workers() { curl -s http://$MASTER_IP:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])'; }
need2() { n=$(workers); if [ "$n" != "2" ]; then echo "ABORT: χρειάζονται 2 workers (βρέθηκαν $n)"; exit 1; fi; }
run() { need2; spark-submit $OPTS $CODE $1 $2 0 base > results/q4_run_$1_$2.log 2>&1; need2; grep TIMING results/q4_run_$1_$2.log; }
run cross 0
run nn 0
for r in 1 2 3; do
  run cross $r
  run nn $r
done
run nn_plain 1
echo ALL_DONE
