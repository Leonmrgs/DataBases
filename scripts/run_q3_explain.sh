#!/bin/bash
# Query 3: explain για DataFrame και SQL, για κάθε στρατηγική join (χωρίς εκτέλεση του ερωτήματος)
spark-submit --master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/13_q3.py explain all 0 > ~/advdb/results/q3_explain_run.log 2>&1
head -n 14 ~/advdb/results/q3_explain.txt
