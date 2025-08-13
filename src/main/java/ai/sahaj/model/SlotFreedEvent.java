package ai.sahaj.model;

public record SlotFreedEvent(String userId) {
    @Override
    public String toString() {
        return "{\"userId\":\"" + userId + "\"}";
    }
}