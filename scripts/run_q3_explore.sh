#!/bin/bash
# Query 3: διερεύνηση δεδομένων (τύποι, ανωμαλίες elite, ορφανές εγγραφές)
spark-submit --master spark://192.168.2.25:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/12_q3_explore.py > ~/advdb/results/q3_explore_run.log 2>&1
tail -n 3 ~/advdb/results/q3_explore_run.log
echo EXPLORE_DONE
