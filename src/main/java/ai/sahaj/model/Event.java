package ai.sahaj.model;

public record Event(String userId, String deviceId, String contentId, String type, long eventTimestamp) {
}