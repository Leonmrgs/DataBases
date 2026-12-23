#!/bin/bash
# Query 4: έλεγχος: cross με REPARTITION(16) στη διαμόρφωση της σύγκρισης (4 executors x 1 core x 2 GB)
MASTER_IP=192.168.2.10
OPTS="--master spark://$MASTER_IP:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
CODE=~/advdb/code/15_q4.py
cd ~/advdb && mkdir -p results
workers() { curl -s http://$MASTER_IP:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])'; }
need2() { n=$(workers); if [ "$n" != "2" ]; then echo "ABORT: χρειάζονται 2 workers (βρέθηκαν $n)"; exit 1; fi; }
for r in 0 1 2 3; do
  need2; spark-submit $OPTS $CODE cross $r 16 p16 > results/q4_ctrl_cross_p16_$r.log 2>&1; need2
  grep TIMING results/q4_ctrl_cross_p16_$r.log
done
echo CONTROL_DONE
