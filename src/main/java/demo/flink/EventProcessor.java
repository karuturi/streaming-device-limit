package demo.flink;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import sahaj.functions.DeviceLimitProcessWindowFunction;

import java.time.Duration;

@Slf4j
public class EventProcessor {

    private static final String BOOTSTRAP_SERVERS_DEFAULT = "localhost:9094";
    private static final String SOURCE_TOPIC = "streaming-events-1";
    private static final String SINK_TOPIC = "device-notifications-1";

    public static void main(String[] args) {
        String bootstrapServers = BOOTSTRAP_SERVERS_DEFAULT;
        if (args.length > 0) {
            bootstrapServers = args[0];
        }
        //////log.info("Bootstrap servers URL: {}", bootstrapServers);

        //////log.info("Flink job starting");  // Logging used for component test to check container started.
        KafkaConnectorFactory factory = new KafkaConnectorFactory(bootstrapServers);
        execute(StreamExecutionEnvironment.getExecutionEnvironment(),
                factory.kafkaSource(SOURCE_TOPIC),
                factory.kafkaSink(SINK_TOPIC));
        //////log.info("Flink job has finished.");
    }

    protected static void execute(StreamExecutionEnvironment environment, KafkaSource<String> kafkaSource, KafkaSink<String> kafkaSink) {
        try {
            DataStream<String> eventInputStream = environment
                .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");
//            DataStream<Event> eventStream = eventInputStream
//                    .map(new EventParser())
//                    .assignTimestampsAndWatermarks(
//                            WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(20))
//                                    .withTimestampAssigner((event, timestamp) -> event.eventTimestamp())
//                    );
//            SingleOutputStreamOperator<Void> processedStream = eventStream
//                    .keyBy(Event::userId)
//                    .process(new DeviceLimiterProcessFunction());
            DataStream<Tuple2<String, String>> userDeviceStream = eventInputStream
                    .map(new JsonParser());// Group by userId
            System.out.println("start streaming......");
            DataStream<String> alertStream = userDeviceStream.keyBy(tuple -> tuple.f0)
                    .window(SlidingProcessingTimeWindows.of(Duration.ofMinutes(5), Duration.ofMinutes(1))) // 5-minute window, sliding every 1 minute
                    .process(new DeviceLimitProcessWindowFunction());
//            alertStream.print();
            System.out.println("sink to topic");
            alertStream.sinkTo(kafkaSink);
//            DataStream<NotificationEvent> notificationStream = processedStream.getSideOutput(FlinkConstants.NOTIFICATION_OUTPUT_TAG);

//            eventInputStream.map(new NameTransformerFunction()).sinkTo(kafkaSink);
//            notificationStream.map(NotificationEvent::toString).sinkTo(kafkaSink);
            environment.execute("Flink device Job");
        } catch (Exception e) {
            System.out.println("Failed to execute Flink job");
//            throw new RuntimeException("Failed to execute Flink job", e);
        }
    }
}
