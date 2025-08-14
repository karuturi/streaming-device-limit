//package sahaj;
//
//import demo.event.DemoEvent;
//import demo.flink.KafkaConnectorFactory;
//import demo.flink.NameTransformerFunction;
//import lombok.extern.slf4j.Slf4j;
//import org.apache.flink.api.common.eventtime.WatermarkStrategy;
//import org.apache.flink.api.common.serialization.SimpleStringSchema;
//import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
//import org.apache.flink.connector.kafka.sink.KafkaSink;
//import org.apache.flink.connector.kafka.source.KafkaSource;
//import org.apache.flink.streaming.api.datastream.DataStream;
//import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
//import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
//import sahaj.config.FlinkConstants;
//import sahaj.functions.DeviceLimiterProcessFunction;
//import sahaj.functions.EventParser;
//import sahaj.model.Event;
//import sahaj.model.NotificationEvent;
//
//import java.time.Duration;
//
//@Slf4j
//public class EventProcessor {
//
//    private static final String BOOTSTRAP_SERVERS_DEFAULT = "localhost:9094,localhost:9093";
//    private static final String SOURCE_TOPIC = "streaming-events";
//
//    public static void main(String[] args) {
//        String bootstrapServers = BOOTSTRAP_SERVERS_DEFAULT;
//        if (args.length > 0) {
//            bootstrapServers = args[0];
//        }
//        //////log.info("Bootstrap servers URL: {}", bootstrapServers);
//
//        //////log.info("Flink job starting");  // Logging used for component test to check container started.
//        KafkaConnectorFactory factory = new KafkaConnectorFactory(bootstrapServers);
//        execute(StreamExecutionEnvironment.getExecutionEnvironment(),
//                factory.kafkaSource(SOURCE_TOPIC),
//                factory.kafkaSink(FlinkConstants.NOTIFICATION_TOPIC));
//        //////log.info("Flink job has finished.");
//    }
//
//    protected static void execute(StreamExecutionEnvironment env, KafkaSource<String> source, KafkaSink<String> kafkaSink) {
//        try {
//
//            DataStream<String> kafkaStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Flink Kafka Source");
//
//            DataStream<Event> eventStream = kafkaStream
//                    .map(new EventParser())
//                    .assignTimestampsAndWatermarks(
//                            WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(20))
//                                    .withTimestampAssigner((event, timestamp) -> event.eventTimestamp())
//                    );
//
//            SingleOutputStreamOperator<Void> processedStream = eventStream
//                    .keyBy(Event::userId)
//                    .process(new DeviceLimiterProcessFunction());
//
//            DataStream<NotificationEvent> notificationStream = processedStream.getSideOutput(FlinkConstants.NOTIFICATION_OUTPUT_TAG);
//
//            KafkaSink<String> kafkaNotificationSink = KafkaSink.<String>builder()
//                    .setBootstrapServers("localhost:9092")
//                    .setRecordSerializer(KafkaRecordSerializationSchema.builder()
//                            .setTopic(FlinkConstants.NOTIFICATION_TOPIC)
//                            .setValueSerializationSchema(new SimpleStringSchema())
//                            .build()
//                    )
//                    .build();
//
//            notificationStream.map(NotificationEvent::toString).sinkTo(kafkaNotificationSink);
//
//            env.execute("Flink Streaming Device Limiter");
//
//        } catch (Exception e) {
//            ////log.error("Failed to execute Flink job", e);
//            throw new RuntimeException("Failed to execute Flink job", e);
//        }
//    }
//}
