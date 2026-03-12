# Kafka Spring EDA

Ce document détaille les cas d'usage pour la mise en place, la gestion et l'exploitation d'une architecture orientée événements (EDA) avec Kafka et Spring Boot. Chaque section est structurée sous la forme **Contexte > Problème > Solution** afin de guider l'utilisateur dans la résolution de problématiques courantes.

---

## 1. Déploiement de l'Infrastructure
### Contexte
L'initialisation d'un environnement de développement distribué nécessitant Kafka.

**Problème :**
Comment obtenir rapidement un cluster Kafka fonctionnel et isolé sans installation lourde sur la machine locale ?

**Solution :**
L'utilisation de **Docker Compose** permet de conteneuriser et d'orchestrer les services nécessaires.

**Commande :**
```shell
docker-compose -f docker-compose.yml up -d
```
![start-kafka.png](images/start-kafka.png)

---

## 2. Validation de la Connectivité Broker
### Contexte
Une instance Kafka vient d'être démarrée et nécessite une validation avant intégration applicative.

**Problème :**
Comment s'assurer que le broker est accessible et capable de traiter les messages (création de topics, production, consommation) ?

**Solution :**
L'exécution des outils CLI Kafka (`kafka-topics`, `kafka-console-producer`, `kafka-console-consumer`) directement au sein du conteneur permet de tester la chaîne complète.

**Séquence de validation :**

1.  **Création d'un topic :**
    ```shell
    docker exec -it broker kafka-topics --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
    ```
    ![create-test-topic.png](images/create-test-topic.png)

2.  **Vérification de l'existence du topic :**
    ```shell
    docker exec -it broker kafka-topics --list --bootstrap-server localhost:9092
    ```
    ![verify-test-topic.png](images/verify-test-topic.png)

3.  **Test de production de message :**
    ```shell
    docker exec -it broker kafka-console-producer --broker-list localhost:9092 --topic test-topic
    ```
    ![kafka-console-producer.png](images/kafka-console-producer.png)

4.  **Test de consommation de message :**
    ```shell
    docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic test-topic --from-beginning
    ```
    ![kafka-console-consumer.png](images/kafka-console-consumer.png)

---

## 3. Exposition d'Événements via HTTP
### Contexte
L'intégration de systèmes tiers (Web, Mobile) ne communiquant que par protocoles synchrones (HTTP/REST).

**Problème :**
Comment permettre à une application cliente standard d'injecter des événements dans le bus Kafka de manière asynchrone ?

**Solution :**
La mise en place d'un **Service Producer** encapsulé dans un contrôleur REST Spring Boot. Ce service agit comme une passerelle, transformant les requêtes HTTP en messages Kafka.

**Vérification :**
```shell
# 1. Création des topics métier
docker exec -it broker kafka-topics --create --topic T1 --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec -it broker kafka-topics --create --topic T2 --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# 2. Surveillance des topics pour valider la réception depuis l'API REST
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T1 --from-beginning
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T2 --from-beginning
```

![producer-controller](images/producer-controller.png)

---

## 4. Traitement Asynchrone des Messages
### Contexte
La nécessité de découpler les services producteurs des services consommateurs pour améliorer la résilience et la scalabilité.

**Problème :**
Comment traiter les flux d'informations entrants sans bloquer l'émetteur et en garantissant un traitement ultérieur ?

**Solution :**
L'implémentation d'un **Service Consumer** (via Spring Cloud Stream ou Kafka Listener) qui s'abonne aux topics concernés et déclenche les logiques métier à réception des messages.

**Vérification :**
```shell
# Surveillance du topic consommé par le service (ex: T2)
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T2 --from-beginning
```

![consumer-service](images/consumer-service.png)

---

## 5. Simulation de Flux Continus
### Contexte
Le besoin de tester la charge du système ou de simuler des capteurs IoT émettant des données périodiques.

**Problème :**
Comment générer un flux de données constant et automatisé sans intervention humaine ?

**Solution :**
L'utilisation d'un **Bean Supplier** (Spring Cloud Function) configuré pour émettre des événements à intervalle régulier vers un topic dédié.

**Vérification :**
```shell
# Lecture du flux généré automatiquement sur le topic T3
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T3 --from-beginning
```

![suplier-service](images/suplier-service.png)

---

## 6. Analyse de Flux en Temps Réel (Stream Processing)
### Contexte
L'exploitation des données volatiles pour en extraire des métriques instantanées (agrégations, fenêtrage temporel).

**Problème :**
Comment transformer des données brutes en indicateurs métier exploitables en temps réel ?

**Solution :**
L'intégration de **Kafka Streams** pour opérer des transformations (map, filter, reduce) directement sur les flux. Les résultats sont ensuite exposés via une API (Interactive Query).

**Vérification du flux de sortie (T4) :**
```shell
docker exec --interactive --tty broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T4 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```
![service-de-data-analytics-real-ime](images/service-de-data-analytics-real-ime.png)

### Visualisation des Données
L'accès aux métriques calculées se fait via des points de terminaison dédiés.

**Endpoint API :** `http://localhost:8080/analytics`

![api-streams](images/api-streams.png)

**Graphique :**

![web-ui-stream](images/web-ui-stream.gif)
