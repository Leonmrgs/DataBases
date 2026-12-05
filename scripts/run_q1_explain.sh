#!/bin/bash
spark-submit --master spark://192.168.2.25:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/10_q1.py explain df 0 > ~/advdb/results/q1_explain_run.log 2>&1
tail -n 5 ~/advdb/results/q1_explain_run.log
