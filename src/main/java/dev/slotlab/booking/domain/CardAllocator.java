package dev.slotlab.booking.domain;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.List;
import java.util.OptionalLong;

public final class CardAllocator {

    private CardAllocator() {
    }

    public static OptionalLong allocateFirstFit(List<CardAvailability> cards, int startSlot, int nSlots) {
        if (cards == null || cards.isEmpty()) {
            return OptionalLong.empty();
        }
        return cards.stream()
                .sorted(Comparator.comparingLong(CardAvailability::cardId))
                .filter(card -> card.isRangeFree(startSlot, nSlots))
                .mapToLong(CardAvailability::cardId)
                .findFirst();
    }

    public static int computeHashedStartIndex(long userId, String idemKey, int cardCount) {
        if (cardCount <= 0) {
            throw new IllegalArgumentException("cardCount must be positive");
        }
        if (idemKey == null) {
            throw new IllegalArgumentException("idemKey is required");
        }
        byte[] digest = sha256((userId + ":" + idemKey).getBytes(StandardCharsets.UTF_8));
        long unsigned64 = ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
        return (int) Long.remainderUnsigned(unsigned64, cardCount);
    }

    public static OptionalLong allocateCyclicHashed(
            List<CardAvailability> cards,
            int startSlot,
            int nSlots,
            long userId,
            String idemKey
    ) {
        if (cards == null || cards.isEmpty()) {
            return OptionalLong.empty();
        }
        List<CardAvailability> sorted = cards.stream()
                .sorted(Comparator.comparingLong(CardAvailability::cardId))
                .toList();
        int size = sorted.size();
        int startIdx = computeHashedStartIndex(userId, idemKey, size);
        for (int offset = 0; offset < size; offset++) {
            CardAvailability candidate = sorted.get((startIdx + offset) % size);
            if (candidate.isRangeFree(startSlot, nSlots)) {
                return OptionalLong.of(candidate.cardId());
            }
        }
        return OptionalLong.empty();
    }

    private static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
