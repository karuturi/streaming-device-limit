package sahaj.functions;

import org.apache.flink.api.common.functions.OpenContext;
import sahaj.config.FlinkConstants;
import sahaj.model.Event;
import sahaj.model.NotificationEvent;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;


import java.util.Map;

public class DeviceLimiterProcessFunction extends KeyedProcessFunction<String, Event, Void> {
    private transient MapState<String, Long> activeDevices;

    @Override
    public void open(OpenContext parameters) {
        activeDevices = getRuntimeContext().getMapState(new MapStateDescriptor<>("activeDevices", Types.STRING, Types.LONG));
    }

    private void freeSlot(String deviceId, Context ctx) throws Exception {
        activeDevices.remove(deviceId);
        ctx.output(FlinkConstants.NOTIFICATION_OUTPUT_TAG, new NotificationEvent(ctx.getCurrentKey(), FlinkConstants.TYPE_SLOT_FREED));
    }

    @Override
    public void processElement(Event event, Context ctx, Collector<Void> out) throws Exception {
        String deviceId = event.deviceId();
        boolean isPlay = event.type().equalsIgnoreCase("playing");
        Long currentTimer = activeDevices.get(deviceId);

        if (isPlay) {
            if (currentTimer == null) {
                int count = 0;
                for (String ignored : activeDevices.keys()) count++;
                if (count >= FlinkConstants.MAX_DEVICES) {
                    ctx.output(FlinkConstants.NOTIFICATION_OUTPUT_TAG, new NotificationEvent(event.userId(), FlinkConstants.TYPE_LIMIT_REACHED));
                    return;
                }
            } else {
                ctx.timerService().deleteEventTimeTimer(currentTimer);
            }
            long newTimer = ctx.timestamp() + FlinkConstants.DEVICE_TIMEOUT.toMillis();
            ctx.timerService().registerEventTimeTimer(newTimer);
            activeDevices.put(deviceId, newTimer);
        } else {
            if (currentTimer != null) {
                ctx.timerService().deleteEventTimeTimer(currentTimer);
                freeSlot(deviceId, ctx);
            }
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Void> out) throws Exception {
        for (Map.Entry<String, Long> entry : activeDevices.entries()) {
            if (entry.getValue().equals(timestamp)) {
                freeSlot(entry.getKey(), ctx);
                break;
            }
        }
    }
}