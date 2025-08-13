package ai.sahaj;

import ai.sahaj.config.FlinkConstants;
import ai.sahaj.functions.DeviceLimiterProcessFunction;
import ai.sahaj.functions.EventParser;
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

import java.time.Duration;

public class FlinkDeviceLimiter {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("streaming-events")
                .setGroupId("device-limiter-group")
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

        KafkaSink<String> kafkaNotificationSink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(FlinkConstants.NOTIFICATION_TOPIC)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build()
                )
                .build();

        notificationStream.map(NotificationEvent::toString).sinkTo(kafkaNotificationSink);

        env.execute("Flink Streaming Device Limiter");
    }
}