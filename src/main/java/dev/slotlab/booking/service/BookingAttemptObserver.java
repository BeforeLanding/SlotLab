package dev.slotlab.booking.service;

@FunctionalInterface
public interface BookingAttemptObserver {

    BookingAttemptObserver NOOP = (userId, idemKey, attempt, chosenCardId) -> {};

    void afterV2CandidateSelected(long userId, String idemKey, int attempt, long chosenCardId);
}
