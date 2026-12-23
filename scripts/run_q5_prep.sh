#!/bin/bash
# Query 5: προετοιμασία. (1) diag: ποσοτικά στοιχεία (αποκλεισμοί, ACS, πίνακες zip), (2) explain: πλάνο πριν την εκτέλεση.
# Διαμόρφωση: 4 executors x (1 core, 2 GB), driver 1 GB.
OPTS="--master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 1g"
CODE=~/advdb/code/17_q5.py
RES=~/advdb/results
n=$(curl -s http://192.168.2.10:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])')
if [ "$n" != "2" ]; then echo "ABORT: aliveworkers=$n (πρέπει 2)"; exit 1; fi
echo "=== diag $(date +%T) ==="
spark-submit $OPTS $CODE diag 0 diag > $RES/q5_diag_run.log 2>&1
echo "=== explain $(date +%T) ==="
spark-submit $OPTS $CODE explain 0 explain > $RES/q5_explain_run.log 2>&1
ls -l $RES/q5_diag.txt $RES/q5_explain.txt
echo PREP_DONE
