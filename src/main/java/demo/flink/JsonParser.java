package demo.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;

public class JsonParser implements MapFunction<String, Tuple2<String, String>> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Tuple2<String, String> map(String value) throws Exception {
        try {
            JsonNode jsonNode = objectMapper.readTree(value);
            String userId = jsonNode.get("userId").asText();
            String deviceId = jsonNode.get("deviceId").asText();
            return new Tuple2<>(userId, deviceId);
        } catch (Exception e) {
            // Log and ignore malformed JSON
            System.err.println("Skipping malformed JSON: " + value);
            return null;
        }
    }
}
