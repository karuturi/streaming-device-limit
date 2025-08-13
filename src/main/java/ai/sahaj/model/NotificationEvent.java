package ai.sahaj.model;

public record NotificationEvent(String userId, String type) {
    @Override
    public String toString() {
        return "{\"userId\":\"" + userId + "\",\"type\":\"" + type + "\"}";
    }
}
