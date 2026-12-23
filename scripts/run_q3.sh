#!/bin/bash
# Query 3: 4 executors x (1 core, 2 GB), driver 2 GB, AQE ενεργό (προεπιλογή). Κάθε επανάληψη = νέα εφαρμογή, χωρίς cache.
# Πρώτα μία εκτέλεση προθέρμανσης (rep=0, δεν μετράει: γεμίζει η page cache με τα Parquet),
# μετά 3 επαναλήψεις όπου οι διαμορφώσεις εναλλάσσονται (default df/sql, και hints BROADCAST/MERGE/SHUFFLE_HASH στο DataFrame).
# Πριν και μετά από κάθε εκτέλεση ελέγχεται ότι το Master βλέπει 2 ζωντανούς workers· αλλιώς το script σταματά.
MASTER_IP=192.168.2.10
OPTS="--master spark://$MASTER_IP:7077 --executor-cores 1 --executor-memory 2g --total-executor-cores 4 --driver-memory 2g"
CODE=~/advdb/code/13_q3.py
mkdir -p ~/advdb/results
workers() { curl -s http://$MASTER_IP:8080/json/ | python3 -c 'import sys,json; print(json.load(sys.stdin)["aliveworkers"])' 2>/dev/null; }
need2() {
  n=$(workers)
  echo "    [workers alive: ${n:-?} @ $(date +%T)]"
  if [ "$n" != "2" ]; then echo "ABORT: χρειάζονται 2 workers, βρέθηκαν ${n:-?}"; exit 1; fi
}
run() {  # api strategy rep
  need2
  echo "=== q3 api=$1 strategy=$2 rep=$3 $(date +%T) ==="
  spark-submit $OPTS $CODE $1 $2 $3 > ~/advdb/results/q3_run_$1_$2_aqeon_$3.log 2>&1
  grep -E "TIMING" ~/advdb/results/q3_run_$1_$2_aqeon_$3.log | head -2
  need2
}
run df default 0
for r in 1 2 3; do
  run df default $r
  run sql default $r
  run df broadcast $r
  run df merge $r
  run df shuffle_hash $r
done
echo ALL_DONE
