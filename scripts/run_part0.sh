#!/bin/bash
for r in 1 2 3; do
  for v in json_infer json_schema parquet; do
    spark-submit --master spark://192.168.2.10:7077 \
      --executor-cores 1 --executor-memory 2g --total-executor-cores 4 \
      --driver-memory 2g \
      ~/advdb/code/02_part0_timing.py $v $r 2>&1 | grep RESULT
  done
done
