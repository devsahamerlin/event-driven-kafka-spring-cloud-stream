## Démarrer Zookeeper et Kafka avec Docker Compose
```shell
docker-compose -f docker-compose.yml up -d
```
![start-kafka.png](images/start-kafka.png)

## Tester avec Kafka-console-producer et kafka-console-consumer
- Creer un topic nommé "test-topic"
```shell
docker exec -it broker kafka-topics --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```
![create-test-topic.png](images/create-test-topic.png)

- Vérifier que le topic a été créé
```shell
docker exec -it broker kafka-topics --list --bootstrap-server localhost:9092
```
![verify-test-topic.png](images/verify-test-topic.png)

- Ouvrir un terminal pour le producteur

```shell
docker exec -it broker kafka-console-producer --broker-list localhost:9092 --topic test-topic
```
![kafka-console-producer.png](images/kafka-console-producer.png)

- Ouvrir un autre terminal pour le consommateur
```shell
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic test-topic --from-beginning
```
![kafka-console-consumer.png](images/kafka-console-consumer.png)

## Service Producer KAFKA via un Rest Controller
```shell
# Creer un topic nommé "page-event-topic"
docker exec -it broker kafka-topics --create --topic T1 --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it broker kafka-topics --create --topic T2 --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T1 --from-beginning

docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T2 --from-beginning
```

![producer-controller](images/producer-controller.png)

## Service Consumer KAFKA via PageEventHandler

```she
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T2 --from-beginning
```



![consumer-service](images/consumer-service.png)

## Un Service Supplier KAFKA

```she
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T3 --from-beginning
```



![suplier-service](images/suplier-service.png)

## Service de Data Analytics Real Time Stream Processing avec Kaflka Streams

```shell
docker exec --interactive --tty broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T4 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

![service-de-data-analytics-real-ime](images/service-de-data-analytics-real-ime.png)

---
### API Stream: `http://localhost:8080/analytics`

![api-streams](images/api-streams.png)

---
### Web UI

![web-ui-stream](images/web-ui-stream.gif)


