package dev.slotlab.booking.domain;

public enum LockStrategy {
    V1_POOL("v1_pool"),
    V2_CARD("v2_card"),
    V2_CARD_HASHED("v2_card_hashed");

    private final String metricTag;

    LockStrategy(String metricTag) {
        this.metricTag = metricTag;
    }

    public String metricTag() {
        return metricTag;
    }

    public boolean isCardLevel() {
        return this == V2_CARD || this == V2_CARD_HASHED;
    }
}
