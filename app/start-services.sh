#!/bin/bash
# Starts every service inside hadoop-master: HDFS + YARN, HBase (and its ZooKeeper), Kafka.
# Run it once after `docker compose up -d`:
#   docker exec -it mp-hadoop-master bash /root/projet/start-services.sh

echo "=== 1/4 Hadoop (HDFS + YARN) ==="
/root/start-hadoop.sh
hdfs dfsadmin -safemode wait

echo "=== 2/4 HBase (also starts ZooKeeper on :2181) ==="
start-hbase.sh
hbase-daemon.sh start rest -p 8070
sleep 10

echo "=== 3/4 Kafka broker (uses the same ZooKeeper) ==="
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
sleep 10
if ! jps | grep -q " Kafka$"; then
  echo "Waiting for stale ZooKeeper session to clear, retrying Kafka..."
  sleep 15
  kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
  sleep 10
fi

echo "=== 4/4 Kafka topic + HDFS folder ==="
kafka-topics.sh --create --if-not-exists --topic purchases \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
hdfs dfs -mkdir -p /projet

echo
jps
echo
echo "Ready. UIs: HDFS http://localhost:9870 | YARN http://localhost:8088 | HBase http://localhost:16010"
