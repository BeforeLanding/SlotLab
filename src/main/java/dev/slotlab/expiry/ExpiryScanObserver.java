package dev.slotlab.expiry;

import dev.slotlab.expiry.mapper.ExpiryCandidate;

import java.time.Instant;
import java.util.List;

public interface ExpiryScanObserver {

    ExpiryScanObserver NOOP = new ExpiryScanObserver() {};

    default void onPageFetched(Instant cutoff, int pageNumber, List<ExpiryCandidate> candidates) {
    }

    default void beforeProcessCandidate(Instant cutoff, ExpiryCandidate candidate) {
    }

    default void afterProcessCandidate(Instant cutoff, ExpiryCandidate candidate, String outcome) {
    }
}
