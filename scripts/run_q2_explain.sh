#!/bin/bash
spark-submit --master spark://192.168.2.25:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/11_q2.py explain 0 > ~/advdb/results/q2_explain_run.log 2>&1
tail -n 5 ~/advdb/results/q2_explain_run.log
