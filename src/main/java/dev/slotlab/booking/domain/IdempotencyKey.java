package dev.slotlab.booking.domain;

import java.util.regex.Pattern;

public record IdempotencyKey(String value) {

    private static final Pattern VALID_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{1,96}$");

    public IdempotencyKey {
        if (value == null || !VALID_PATTERN.matcher(value).matches()) {
            throw SlotLabDomainException.badRequest(
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key must match ^[A-Za-z0-9_-]{1,96}$"
            );
        }
    }

    public static IdempotencyKey of(String raw) {
        return new IdempotencyKey(raw);
    }
}
