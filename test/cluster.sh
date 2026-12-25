#!/bin/bash
# A real Kafka for test/run.mjs: one controller and three brokers on this machine. KAFKA=<unpacked Kafka> DATA=<empty folder> bash test/cluster.sh up | stop <n> | start <n> | down
set -e; D=${DATA:?}; K=${KAFKA:?}; export KAFKA_HEAP_OPTS="-Xmx400m" LOG_DIR=$D/logs
conf() { local n=$1; if [ $n = 9 ]; then echo "process.roles=controller
listeners=CONTROLLER://localhost:19099"; else echo "process.roles=broker
listeners=PLAINTEXT://localhost:1909$n
broker.rack=r$n"; fi; echo "node.id=$n
controller.quorum.bootstrap.servers=localhost:19099
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$D/data$n
group.initial.rebalance.delay.ms=0
offsets.topic.num.partitions=3
transaction.state.log.num.partitions=3
share.coordinator.state.topic.num.partitions=3
auto.create.topics.enable=false
auto.leader.rebalance.enable=false
log.cleaner.backoff.ms=300"; }
case $1 in
up) mkdir -p $D/logs; ID=$($K/bin/kafka-storage.sh random-uuid); for n in 9 1 2 3; do conf $n > $D/$n.properties; $K/bin/kafka-storage.sh format -t $ID -c $D/$n.properties $([ $n = 9 ] && echo --standalone) > /dev/null; bash $0 start $n; done;;
start) n=$2; nohup $K/bin/kafka-server-start.sh $D/$n.properties > $D/$n.log 2>&1 & echo $! > $D/$2.pid; for i in $(seq 60); do grep -q "Kafka Server started" $D/$2.log && exit 0; sleep .5; done; tail -5 $D/$2.log; exit 1;;
stop) kill $(cat $D/$2.pid); while kill -0 $(cat $D/$2.pid) 2> /dev/null; do sleep .2; done;;
down) for n in 1 2 3 9; do kill $(cat $D/$n.pid) 2> /dev/null || true; done;;
esac
