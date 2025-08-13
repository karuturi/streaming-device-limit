✦ The FlinkDeviceLimiter application is a Flink streaming job designed to limit the number of concurrent devices a user can use for streaming.

Here's the current code flow and what each part does:

1. `FlinkDeviceLimiter.java` (Main Application):
    * Sets up the Flink StreamExecutionEnvironment.
    * Configures a Kafka Source to read incoming streaming events from the streaming-events topic.
    * Parses these raw string events into structured Event objects using EventParser.
    * Applies watermarks to the Event stream for time-based processing.
    * Keys the stream by `userId`: This ensures that all events for a specific user are processed by the same Flink task, allowing for accurate state management per
      user.
    * Applies the core logic using DeviceLimiterProcessFunction.
    * Retrieves a side output stream for NotificationEvents from the DeviceLimiterProcessFunction.
    * Configures a Kafka Sink to send these NotificationEvents to the device-notifications topic.
    * Executes the Flink job.

2. `Event.java` (Data Model):
    * A record class representing an incoming streaming event, containing userId, deviceId, contentId, type (e.g., "playing", "stopped"), and eventTimestamp.

3. `NotificationEvent.java` (Data Model):
    * A record class representing an outgoing notification, containing userId and type (e.g., "SLOT_FREED", "LIMIT_REACHED"). It includes a toString() method to
      serialize to JSON for Kafka.

4. `FlinkConstants.java` (Configuration):
    * Holds static constants such as MAX_DEVICES (the maximum allowed concurrent devices), DEVICE_TIMEOUT (duration after which an inactive device is considered
      freed), the OutputTag for notifications, the NOTIFICATION_TOPIC name, and notification TYPE strings (SLOT_FREED, LIMIT_REACHED).

5. `EventParser.java` (Data Transformation):
    * A Flink MapFunction that takes raw JSON strings from Kafka, parses them using ObjectMapper, and transforms them into Event objects.

6. `DeviceLimiterProcessFunction.java` (Core Logic):
    * A Flink KeyedProcessFunction that operates on a per-user basis (keyed by userId).
    * State Management: Uses MapState<String, Long> activeDevices to store the deviceId and its last activity timestamp for each active device of a user.
    * `processElement` Method:
        * When a "playing" event arrives:
            * Checks if the device is already active. If so, it updates its timestamp and resets its timer.
            * If it's a new device, it checks if the MAX_DEVICES limit has been reached. If the limit is reached, it emits a NotificationEvent of type LIMIT_REACHED
              to the side output and rejects the event (does not add the device).
            * If the limit is not reached, it adds the device to activeDevices and registers an event-time timer for DEVICE_TIMEOUT.
        * When a "stopped" event arrives:
            * Removes the device from activeDevices and cancels its timer.
            * Emits a NotificationEvent of type SLOT_FREED to the side output.
    * `onTimer` Method:
        * When a registered timer fires (meaning a device has been inactive for DEVICE_TIMEOUT):
            * Removes the device from activeDevices.
            * Emits a NotificationEvent of type SLOT_FREED to the side output.

In summary: The application consumes streaming events, tracks active devices per user, enforces a configurable device limit, and publishes notifications to a Kafka
topic when the limit is reached or a device slot becomes free (either by explicit stop or timeout). The previous Redis integration has been removed.

```mermaid
flowchart TD
    A[Start FlinkDeviceLimiter] --> B[Set up StreamExecutionEnvironment]
    B --> C[Configure Kafka Source for streaming-events]
    C --> D[Parse events using EventParser]
    D --> E[Apply watermarks to Event stream]
    E --> F[Key stream by userId]
    F --> G[Apply DeviceLimiterProcessFunction]
    G --> H[Retrieve side output for NotificationEvents]
    H --> I[Configure Kafka Sink for device-notifications]
    I --> J[Execute Flink job]
    J --> K[End]

    subgraph "Data Models"
        D1[Event.java] --> D2[NotificationEvent.java]
    end

    subgraph "Configuration"
        C1[FlinkConstants.java]
    end

    subgraph "Data Transformation"
        T1[EventParser.java]
    end

    subgraph "Core Logic"
        L1[DeviceLimiterProcessFunction.java]
    end

    B --> C1
    D --> T1
    F --> L1
```