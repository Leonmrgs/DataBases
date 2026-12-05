#!/bin/bash
# Query 4: κλιμάκωση της ταχύτερης εκδοχής: 2 executors x 3 GB, με 1, 2, 4 cores ο καθένας.
# Χρήση: run_q4_scaling.sh <cross|nn>
V=${1:?usage: run_q4_scaling.sh cross|nn}
MASTER_IP=192.168.2.25
CODE=~/advdb/code/15_q4.py
PARTS=16   # σταθερό για όλες τις ρυθμίσεις, ώστε να αλλάζουν μόνο οι πυρήνες
cd ~/advdb && mkdir -p results
workers() { curl -s http://$MASTER_IP:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])'; }
need2() { n=$(workers); if [ "$n" != "2" ]; then echo "ABORT: χρειάζονται 2 workers (βρέθηκαν $n)"; exit 1; fi; }
run() { # $1=cores $2=rep
  need2
  spark-submit --master spark://$MASTER_IP:7077 --executor-memory 3g --executor-cores $1 --total-executor-cores $(( 2 * $1 )) --driver-memory 2g \
    $CODE $V $2 $PARTS c$1 > results/q4_scal_${V}_c$1_$2.log 2>&1
  need2; grep TIMING results/q4_scal_${V}_c$1_$2.log
}
for c in 1 2 4; do run $c 0; done
for r in 1 2 3; do
  for c in 1 2 4; do run $c $r; done
done
echo SCALING_DONE
