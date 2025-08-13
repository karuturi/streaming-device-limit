package ai.sahaj;

import ai.sahaj.config.FlinkConstants;
import ai.sahaj.functions.EventParser;
import ai.sahaj.functions.DeviceLimiterProcessFunction;
import ai.sahaj.model.Event;
import ai.sahaj.model.NotificationEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class FlinkDeviceLimiterIntegrationTest {

    private static KafkaContainer kafka;
    private static KafkaProducer<String, String> kafkaProducer;

    private static final String INPUT_TOPIC = "streaming-events";
    private static final String NOTIFICATION_TOPIC = FlinkConstants.NOTIFICATION_TOPIC;

    @BeforeAll
    static void setup() {
        try {
            kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));
            kafka.start();

        } catch (IllegalStateException e) {
            System.err.println("Error starting Testcontainers: " + e.getMessage());
            System.err.println("Please ensure Docker is running and accessible.");
            throw e;
        }

        Properties producerProps = new Properties();
        producerProps.put("bootstrap.servers", kafka.getBootstrapServers());
        producerProps.put("key.serializer", StringSerializer.class.getName());
        producerProps.put("value.serializer", StringSerializer.class.getName());
        kafkaProducer = new KafkaProducer<>(producerProps);
    }

    @AfterAll
    static void tearDown() {
        if (kafkaProducer != null) {
            kafkaProducer.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    private void sendEvent(String userId, String deviceId, String contentId, String type, long timestamp) {
        String eventJson = String.format(
                "{\"userId\":\"%s\",\"deviceId\":\"%s\",\"contentId\":\"%s\",\"type\":\"%s\",\"eventDateTime\":\"%s\"}",
                userId, deviceId, contentId, type, java.time.Instant.ofEpochMilli(timestamp).toString()
        );
        kafkaProducer.send(new ProducerRecord<>(INPUT_TOPIC, userId, eventJson));
        kafkaProducer.flush();
    }

    private KafkaConsumer<String, String> createKafkaConsumer(String topic) {
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID().toString());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(consumerProps);
    }

    @Test
    void testDeviceLimiterFlow() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // Configure Kafka Source
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafka.getBootstrapServers())
                .setTopics(INPUT_TOPIC)
                .setGroupId("device-limiter-group-" + UUID.randomUUID().toString())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Flink Kafka Source");

        DataStream<Event> eventStream = kafkaStream
                .map(new EventParser())
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(20))
                                .withTimestampAssigner((event, timestamp) -> event.eventTimestamp())
                );

        SingleOutputStreamOperator<Void> processedStream = eventStream
                .keyBy(Event::userId)
                .process(new DeviceLimiterProcessFunction());

        DataStream<NotificationEvent> notificationStream = processedStream.getSideOutput(FlinkConstants.NOTIFICATION_OUTPUT_TAG);

        // Configure Kafka Sink for notifications
        KafkaSink<String> kafkaNotificationSink = KafkaSink.<String>builder()
                .setBootstrapServers(kafka.getBootstrapServers())
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(NOTIFICATION_TOPIC)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build()
                )
                .build();
        notificationStream.map(NotificationEvent::toString).sinkTo(kafkaNotificationSink);

        // Execute Flink job in a separate thread
        Thread flinkJobThread = new Thread(() -> {
            try {
                env.execute("Flink Streaming Device Limiter Integration Test");
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        flinkJobThread.start();

        // Give Flink some time to start and process
        Thread.sleep(5000);

        String userId = "user_test_1";

        // Test Case 1: Device limit exceeded
        sendEvent(userId, "device_A", "content_1", "playing", 1000L);
        sendEvent(userId, "device_B", "content_2", "playing", 1001L);
        sendEvent(userId, "device_C", "content_3", "playing", 1002L);
        sendEvent(userId, "device_D", "content_4", "playing", 1003L); // Should be rejected

        Thread.sleep(2000);

        // Test Case 2: Device timeout (simulate by advancing time and sending another event)
        sendEvent(userId, "device_A", "content_1", "playing", 1000L + FlinkConstants.DEVICE_TIMEOUT.toMillis() + 1000L); // Advance time
        Thread.sleep(2000);

        // Test Case 3: Stop playing event
        sendEvent(userId, "device_B", "content_2", "stopped", 1000L + FlinkConstants.DEVICE_TIMEOUT.toMillis() + 2000L);
        Thread.sleep(2000);

        // Verify notifications from Kafka
        KafkaConsumer<String, String> notificationConsumer = createKafkaConsumer(NOTIFICATION_TOPIC);
        notificationConsumer.subscribe(Collections.singletonList(NOTIFICATION_TOPIC));

        AtomicInteger limitReachedCount = new AtomicInteger(0);
        AtomicInteger slotFreedCount = new AtomicInteger(0);

        long startTime = System.currentTimeMillis();
        while (System.currentTimeMillis() - startTime < 10000 && (limitReachedCount.get() < 1 || slotFreedCount.get() < 2)) { // Wait up to 10 seconds for notifications
            notificationConsumer.poll(Duration.ofMillis(100)).forEach(record -> {
                System.out.println("Received notification: " + record.value());
                if (record.value().contains(FlinkConstants.TYPE_LIMIT_REACHED)) {
                    limitReachedCount.incrementAndGet();
                } else if (record.value().contains(FlinkConstants.TYPE_SLOT_FREED)) {
                    slotFreedCount.incrementAndGet();
                }
            });
        }
        notificationConsumer.close();

        assertEquals(1, limitReachedCount.get(), "Expected one LIMIT_REACHED notification.");
        assertTrue(slotFreedCount.get() >= 2, "Expected at least two SLOT_FREED notifications (one for timeout, one for stopped).");

        flinkJobThread.interrupt();
        flinkJobThread.join();
    }
}