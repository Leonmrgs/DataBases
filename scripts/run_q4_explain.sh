#!/bin/bash
# Query 4: πλάνα (explain) των τριών εκδοχών, χωρίς εκτέλεση
spark-submit --master spark://192.168.2.10:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g ~/advdb/code/15_q4.py explain 0 > ~/advdb/results/q4_explain_run.log 2>&1
grep -E "^(cross|nn|nn_plain) " ~/advdb/results/q4_explain_run.log
tail -n 3 ~/advdb/results/q4_explain_run.log | cut -c1-300
echo EXPLAIN_DONE
