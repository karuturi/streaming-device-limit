package ai.sahaj.config;

import ai.sahaj.model.NotificationEvent;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

public class FlinkConstants {
    public static final OutputTag<NotificationEvent> NOTIFICATION_OUTPUT_TAG = new OutputTag<NotificationEvent>("device-notifications") {};

    public static final String NOTIFICATION_TOPIC = "device-notifications";

    public static final int MAX_DEVICES = 3;
    public static final Duration DEVICE_TIMEOUT = Duration.ofMinutes(10);

    public static final String TYPE_SLOT_FREED = "SLOT_FREED";
    public static final String TYPE_LIMIT_REACHED = "LIMIT_REACHED";
}