#!/bin/bash
# Query 6: αποτελέσματα, διαγνωστικά και πλάνα. 4 executors x (1 core, 2 GB), driver 2 GB.
OPTS="--master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
need2() {
  n=$(curl -s http://192.168.2.10:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])')
  if [ "$n" != "2" ]; then echo "ABORT: aliveworkers=$n (πρέπει 2)"; exit 1; fi
}
for m in results explain; do
  need2
  spark-submit $OPTS ~/advdb/code/19_q6.py $m > ~/advdb/results/q6_${m}_run.log 2>&1
  echo "$m exit=$?"
  sleep 3
done
echo PREP_DONE
ls -l ~/advdb/results/q6_result_alpha.txt ~/advdb/results/q6_result_beta.txt ~/advdb/results/q6_diag.txt ~/advdb/results/q6_explain.txt
