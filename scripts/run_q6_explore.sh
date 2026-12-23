#!/bin/bash
# Query 6: εξερεύνηση (GloVe, κατηγορίες Yelp, δοκιμή vector_avg και NEAREST BY). 4 executors x (1 core, 2 GB), driver 2 GB.
OPTS="--master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
n=$(curl -s http://192.168.2.10:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])')
if [ "$n" != "2" ]; then echo "ABORT: aliveworkers=$n (πρέπει 2)"; exit 1; fi
spark-submit $OPTS ~/advdb/code/18_q6_explore.py > ~/advdb/results/q6_explore_run.log 2>&1
tail -3 ~/advdb/results/q6_explore_run.log
ls -l ~/advdb/results/q6_explore.txt
