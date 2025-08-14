package demo.flink;

import demo.event.DemoEvent;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.kafka.common.protocol.types.Field;
import sahaj.config.FlinkConstants;

public class KafkaConnectorFactory {

    private final String bootstrapServers;

    public KafkaConnectorFactory(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public KafkaSource<String> kafkaSource(String sourceTopic) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setTopics(sourceTopic)
                .build();
    }

    public KafkaSink<String> kafkaSink(String sinkTopic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<String>builder()
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .setTopic(sinkTopic)
                                .build())
                .build();
    }
}
