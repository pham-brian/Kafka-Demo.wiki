## Start ZooKeeper and Kafka Server
## create new topic:

kafka-topics.bat --create --zookeeper localhost:2181 --replication-factor 1 --partitions 4 --topic mytopic

Created topic "mytopic".

## build Project

```
mvn clean compile assembly:single
```

## run Project
```
cd target
```
Consumer
```
java -cp kafka-demo-1.0-SNAPSHOT-jar-with-dependencies.jar kafka.consumer.UserConsumer
```
Producer
```
java -cp kafka-demo-1.0-SNAPSHOT-jar-with-dependencies.jar kafka.producer.UserProducer
```
