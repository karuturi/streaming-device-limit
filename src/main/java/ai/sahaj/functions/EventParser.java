package ai.sahaj.functions;

import ai.sahaj.model.Event;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;

public class EventParser implements MapFunction<String, Event> {
    private transient ObjectMapper p;

    @Override
    public Event map(String value) throws Exception {
        if (p == null) p = new ObjectMapper();
        JsonNode n = p.readTree(value);
        return new Event(n.get("userId").asText(), n.get("deviceId").asText(), n.get("contentId").asText(), n.get("type").asText(), Instant.parse(n.get("eventDateTime").asText()).toEpochMilli());
    }
}