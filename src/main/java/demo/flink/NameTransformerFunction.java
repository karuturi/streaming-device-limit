package demo.flink;

import demo.event.DemoEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.MapFunction;

@Slf4j
public class NameTransformerFunction implements MapFunction<String, String> {

    @Override
    public String map(String event) {
        //log.info("Converting event name from {} to {}", event.getName(), event.getName().toUpperCase());

        return event.toUpperCase();
    }
}
