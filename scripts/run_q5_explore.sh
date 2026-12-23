#!/bin/bash
# Query 5: διερεύνηση δεδομένων (ACS, ταχυδρομικοί κώδικες, attributes/hours)
spark-submit --master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/16_q5_explore.py > ~/advdb/results/q5_explore_run.log 2>&1
tail -n 3 ~/advdb/results/q5_explore_run.log | cut -c1-300
echo EXPLORE_DONE
