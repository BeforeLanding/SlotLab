package dev.slotlab.expiry.mapper;

import java.time.Instant;

public record ExpiryCandidate(long id, Instant expiresAt) {
}
