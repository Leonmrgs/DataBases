#!/bin/bash
# Query 3 (προαιρετικό): SHUFFLE_REPLICATE_NL σε δείγμα 0,1% (και των δύο πινάκων)
MASTER_IP=192.168.2.10
OPTS="--master spark://$MASTER_IP:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
workers() { curl -s http://$MASTER_IP:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null; }
for r in 1 2 3; do
  n=$(workers); echo "    [workers alive: ${n:-?} @ $(date +%T)]"
  if [ "$n" != "2" ]; then echo "ABORT: χρειάζονται 2 workers"; exit 1; fi
  echo "=== q3 replicate_nl sample=0.001 rep=$r $(date +%T) ==="
  spark-submit $OPTS ~/advdb/code/13_q3.py df replicate_nl $r 0.001 > ~/advdb/results/q3_run_df_replicate_nl_s0.001_$r.log 2>&1
  grep -E "TIMING" ~/advdb/results/q3_run_df_replicate_nl_s0.001_$r.log | head -2
done
echo ALL_DONE
