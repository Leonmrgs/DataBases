#!/bin/bash
# Query 4: διερεύνηση δεδομένων (ανοιχτά εστιατόρια PA)
spark-submit --master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/14_q4_explore.py > ~/advdb/results/q4_explore_run.log 2>&1
tail -n 3 ~/advdb/results/q4_explore_run.log
echo EXPLORE_DONE
