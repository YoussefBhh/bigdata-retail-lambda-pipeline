#!/bin/bash
# Loads the statistics computed by Spark (HDFS /projet/stats) into the HBase table `sales_stats`
# using ImportTsv (a MapReduce job running on YARN).

echo "=== Create the HBase table (if missing) ==="
echo "exists 'sales_stats'" | hbase shell -n 2>/dev/null | grep -q "does exist" \
  || echo "create 'sales_stats', 'stats'" | hbase shell -n

echo "=== Import HDFS /projet/stats -> HBase sales_stats ==="
export HADOOP_CLASSPATH=$(hbase mapredcp):$HBASE_HOME/conf
hadoop jar $HBASE_HOME/lib/hbase-mapreduce-2.5.8-hadoop3.jar importtsv \
  -Dhbase.zookeeper.quorum=hadoop-master \
  -Dimporttsv.columns=HBASE_ROW_KEY,stats:nb_sales,stats:revenue,stats:avg_basket \
  sales_stats /projet/stats

echo "=== Result ==="
echo "scan 'sales_stats'" | hbase shell -n
