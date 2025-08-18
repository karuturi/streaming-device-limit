package sahaj.functions;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.HashSet;
import java.util.Set;

public class DeviceLimitProcessWindowFunction extends ProcessWindowFunction<Tuple2<String, String>, String, String, TimeWindow> {

    @Override
    public void process(String userId,
                        Context context,
                        Iterable<Tuple2<String, String>> elements,
                        Collector<String> out) throws Exception {

        Set<String> uniqueDevices = new HashSet<>();
        for (Tuple2<String, String> element : elements) {
            uniqueDevices.add(element.f1); // Add deviceId to the set
        }

        if (uniqueDevices.size() > 2) {
            System.out.println("ALERT: User " + userId + " has connected with " + uniqueDevices.size() + " devices in the last 5 minutes.");
            out.collect("ALERT: User " + userId + " has connected with " + uniqueDevices.size() + " devices in the last 5 minutes.");
        }
    }

}