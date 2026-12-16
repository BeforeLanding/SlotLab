package dev.slotlab.support;

import dev.slotlab.common.time.TimeProvider;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.atomic.AtomicReference;

public class MutableTimeProvider implements TimeProvider {

    public static final Instant DEFAULT_TEST_TIME = Instant.parse("2027-01-06T01:00:00Z");

    private final AtomicReference<Instant> current;

    public MutableTimeProvider(Instant initial) {
        this.current = new AtomicReference<>(initial.truncatedTo(ChronoUnit.MICROS));
    }

    public MutableTimeProvider() {
        this(DEFAULT_TEST_TIME);
    }

    @Override
    public Instant now() {
        return current.get();
    }

    public void set(Instant instant) {
        current.set(instant.truncatedTo(ChronoUnit.MICROS));
    }

    public void advance(Duration delta) {
        current.updateAndGet(t -> t.plus(delta).truncatedTo(ChronoUnit.MICROS));
    }
}
