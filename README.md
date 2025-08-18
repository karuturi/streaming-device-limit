# Flink Integration with Kafka Demo

## Overview

Demonstrates running a Flink job that listens to Kafka for messages, transforms the message, then emits the transformed message back to Kafka.

<div style="text-align: center;">
    <img src="resources/flink-kafka-connector.png" alt="Flink demo with Kafka integration" style="max-width: 800px; display: block; margin: 0 auto;" />
</div>

This repo accompanies the following article:

- [Integrating Flink with Kafka](https://www.lydtechconsulting.com/blog-flink-kafka-connector.html): Demonstrating connecting a Flink application to Kafka to consume, process, and produce Kafka events.

## Running the Demo

The demo spins up Flink and Kafka in Docker containers, and steps through building the Flink application and submitting the job via the Flink console.  The Kafka command line tools are used to produce a message to Kafka which the Flink job processes by uppercasing the name, and to consume the resulting transformed message.  The message is in JSON format, containing a name field.  The Flink Kafka Source and Kafka Sink use a JSON deserializer and serializer respectively to marshal the message. 

Build the jar containing the Flink job:
```
mvn clean install
```

Bring up the Flink job and task managers, along with Kafka (and Zookeeper), in Docker containers (defined in `docker-compose.yml`):
```
docker-compose up -d
```

Ensure topics are created before the Flink job is submitted:
```
docker exec -ti kafka kafka-topics --create --topic=demo-inbound --partitions 3 --if-not-exists --bootstrap-server=kafka:9093
docker exec -ti kafka kafka-topics --create --topic=demo-outbound --partitions 3 --if-not-exists --bootstrap-server=kafka:9093
docker exec -ti kafka kafka-topics --list --bootstrap-server=kafka:9093
```

Navigate to the Flink console:
```
localhost:8081
```

Submit the new job:
`Add New` `flink-demo-1.0.0.jar` from the `target` dir.  Click on the jar and enter `Program Arguments`: `kafka:9093` for the Kafka bootstrap servers.  Click `Submit`.

<div style="text-align: center;">
    <img src="resources/flink-submit-job.png" alt="Flink submit new job" style="border: 1px solid black; max-width: 800px; display: block; margin: 0 auto;" />
</div>

The job will now be shown in the `Running Jobs` section:

<div style="text-align: center;">
    <img src="resources/flink-running-job.png" alt="Flink job running" style="border: 1px solid black; max-width: 800px; display: block; margin: 0 auto;" />
</div>

Alternatively to run the Flink application manually (or manually with remote debug enabled):
```
java -jar target/flink-demo-1.0.0.jar
java -agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005 -jar target/flink-kafka-connector-1.0.0.jar
```

## Run locally without a Flink cluster (Kafka in Docker, Flink in-process)

You can run the job directly with `java -jar` without starting a Flink cluster. Kafka will still run in Docker.

1) Start only Kafka (and Zookeeper, UI) from Docker Compose:
```
docker compose up -d zookeeper kafka kafka-ui
```

2) Create the required topics (inside the Kafka container):
```
docker exec -ti kafka kafka-topics --create --topic=streaming-events-1 --partitions 3 --if-not-exists --bootstrap-server=kafka:9093
docker exec -ti kafka kafka-topics --create --topic=device-notifications-1 --partitions 3 --if-not-exists --bootstrap-server=kafka:9093
```

3) Build the runnable jar (choose one):
- Gradle (fat jar):
```
./gradlew clean shadowJar
```
- Maven:
```
mvn clean package
```

4) Run the job locally against Docker Kafka (mapped to localhost:9094):
- Gradle fat jar output:
```
java -jar build/libs/flink-kafka-connector-1.0.0-all.jar localhost:9094
```
- If using Maven jar output, adjust the jar path/name accordingly.

5) Verify I/O using Kafka CLI in the container:
```
# Produce to source topic
docker exec -ti kafka kafka-console-producer --bootstrap-server kafka:9093 --topic streaming-events-1
{"userId":"s1","deviceId":"de1"}

# Consume from sink topic
docker exec -ti kafka kafka-console-consumer --bootstrap-server kafka:9093 --topic device-notifications-1 --from-beginning
```

Stop the local run by interrupting the `java -jar` process (Ctrl+C). To stop Docker services:
```
docker compose down
```

## Final steps: Run with Docker Flink cluster (Gradle)

Use these concise steps to run everything in Docker with the Flink cluster and Kafka.

1) Build fat jar
```
./gradlew clean shadowJar
```

2) Start Docker services (Flink JobManager/TaskManager, Kafka, Zookeeper, UI)
```
docker compose up -d
```

3) Create topics inside Kafka
```
docker exec -it kafka kafka-topics --create --topic streaming-events-1 --partitions 3 --if-not-exists --bootstrap-server kafka:9093
docker exec -it kafka kafka-topics --create --topic device-notifications-1 --partitions 3 --if-not-exists --bootstrap-server kafka:9093
```

4) Submit job to Flink (use Docker network bootstrap `kafka:9093`)
```
JM=$(docker compose ps -q jobmanager)
docker cp build/libs/flink-kafka-connector-1.0.0-all.jar "$JM":/job.jar
docker exec -it "$JM" flink run -d -c demo.flink.EventProcessor /job.jar kafka:9093
```

5) Check Flink UI
- Default: http://localhost:8082

6) Verify I/O
```
# Produce to source topic
docker exec -it kafka kafka-console-producer --bootstrap-server kafka:9093 --topic streaming-events-1
{"userId":"u1","deviceId":"d1"}
{"userId":"u1","deviceId":"d2"}
{"userId":"u1","deviceId":"d3"}

# Consume from sink topic
docker exec -it kafka kafka-console-consumer --bootstrap-server kafka:9093 --topic device-notifications-1 --from-beginning
```

7) Stop
```
docker compose down
```

## Debugging

Run and debug locally without starting a Flink cluster.

### IntelliJ IDEA
- Create an Application run configuration:
  - Main class: `demo.flink.EventProcessor`
  - Program arguments: `localhost:9094`
  - Working directory: project root
- Set breakpoints (e.g., `demo.flink.JsonParser`, `sahaj.functions.DeviceLimitProcessWindowFunction`, `demo.flink.EventProcessor#execute`) and click Debug.

### Gradle (attach debugger)
```
./gradlew run --args 'localhost:9094' --debug-jvm
```
- Attach your IDE debugger to `localhost:5005`.

### Fat jar with JDWP
```
./gradlew shadowJar
java -agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=*:5005 \
  -jar build/libs/flink-kafka-connector-1.0.0-all.jar localhost:9094
```
- Attach your IDE debugger to `localhost:5005` (it will wait because `suspend=y`).

### Helpful tips
- Increase logging in `src/main/resources/logback.xml` if needed.
- To simplify stepping through operators, you can temporarily disable operator chaining in `EventProcessor` before building the pipeline:
```
environment.getConfig().setOperatorChaining(false);
```
- Use Kafka CLI (inside Docker) to test I/O while debugging:
```
# Produce to source topic
docker exec -it kafka kafka-console-producer --bootstrap-server kafka:9093 --topic streaming-events-1
{"userId":"u1","deviceId":"d1"}

# Consume from sink topic
docker exec -it kafka kafka-console-consumer --bootstrap-server kafka:9093 --topic device-notifications-1 --from-beginning
```

Produce a message to Kafka, which the Flink job will consume:
```
docker exec -ti kafka kafka-console-producer --topic demo-inbound --bootstrap-server kafka:9093
{"name":"John Smith"}
```

Consume the message from Kafka, which the Flink job will produce:
```
docker exec -ti kafka kafka-console-consumer --topic demo-outbound --bootstrap-server kafka:9093 --from-beginning
```
Expected output with uppercased name:  `{"name":"JOHN SMITH"}`

## Integration Tests

Flink provides a local embedded mini cluster called `MiniClusterWithClientResource` that is used for integration testing complete jobs.

The `EventProcessorIntegrationTest` uses this to test that the transformer works as expected as events are streamed in. 

## Component Tests

The `EndToEndCT` test demonstrates sending events to a dockerised Kafka that are consumed by the dockerised Flink application, processed and transformed, resulting in outbound events being published that are consumed and asserted on by the test.

<div style="text-align: center;">
    <img src="resources/flink-component-test.png" alt="Component testing the Flink application" style="max-width: 800px; display: block; margin: 0 auto;" />
</div>

The `Dockerfile` includes `$APP_ARGS` in the `ENTRYPOINT` to enable passing in extra args to the Flink application when it is running in the Docker container:  
```
ENTRYPOINT ["sh", "-c", "java ${JAVA_OPTS} -jar /app.jar ${APP_ARGS}"]
```

This is configured to the Kafka bootstrap servers URL `kafka:9092` in the `pom.xml` component test configuration under the `service.application.args` property, along with the other required configuration:
```
<service.name>${project.name}</service.name>
<kafka.enabled>true</kafka.enabled>
<kafka.topics>demo-inbound,demo-outbound</kafka.topics>
<service.startup.//log.message>.*Flink job starting.*</service.startup.//log.message>
<service.application.args>kafka:9092</service.application.args>
```
For more on the component tests see: https://github.com/lydtechconsulting/component-test-framework

Build Flink application jar:
```
mvn clean install
```

Build Docker container:
```
docker build -t ct/flink-kafka-connector:latest .
```

Run tests:
```
mvn test -Pcomponent
```

Run tests leaving containers up:
```
mvn test -Pcomponent -Dcontainers.stayup
```

Manual clean up (if left containers up):
```
docker rm -f $(docker ps -aq)
```

Further docker clean up if network/other issues:
```
docker system prune
docker volume prune
```
