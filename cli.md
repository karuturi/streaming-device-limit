mvn clean package
docker compose up -d
docker exec -ti kafka kafka-topics --create --topic=streaming-events-1 --partitions 3 --if-not-exists --bootstrap-server=kafka:9093
docker exec -ti kafka kafka-topics --create --topic=device-notifications-1 --partitions 3 --if-not-exists --bootstrap-server=kafka:9093
docker exec -ti kafka kafka-topics --list --bootstrap-server=kafka:9093
JM_CONTAINER=$(docker ps --filter name=jobmanager --format={{.ID}})
docker cp target/flink-kafka-connector-1.0.0.jar "${JM_CONTAINER}":/job.jar
docker exec -t -i "${JM_CONTAINER}" flink run -d -c demo.flink.EventProcessor /job.jar kafka:9093
do