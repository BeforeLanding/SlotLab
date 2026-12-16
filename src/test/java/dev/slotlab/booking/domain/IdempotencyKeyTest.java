package dev.slotlab.booking.domain;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IdempotencyKeyTest {

    @Test
    void acceptsValidAsciiKeysAndPreservesCase() {
        IdempotencyKey upper = IdempotencyKey.of("Book_Demo-001");
        IdempotencyKey lower = IdempotencyKey.of("book_demo-001");

        assertThat(upper.value()).isEqualTo("Book_Demo-001");
        assertThat(upper).isNotEqualTo(lower);
        assertThat(IdempotencyKey.of("a".repeat(96)).value()).hasSize(96);
    }

    @Test
    void rejectsNullEmptySpacesNonAsciiAndOverlongKeys() {
        for (String invalid : new String[]{null, "", " ", "book 001", " book-1", "键-001", "a".repeat(97), "key:1"}) {
            assertThatThrownBy(() -> IdempotencyKey.of(invalid))
                    .isInstanceOf(SlotLabDomainException.class)
                    .extracting("httpStatus", "code")
                    .containsExactly(400, "INVALID_IDEMPOTENCY_KEY");
        }
    }
}
