package dev.slotlab;

import org.junit.jupiter.api.Test;

import java.time.ZoneId;

import static org.assertj.core.api.Assertions.assertThat;

class SlotLabBaselineTest {

    @Test
    void verifiesJava21AndLabTimezoneBaseline() {
        assertThat(Runtime.version().feature()).isEqualTo(21);
        assertThat(ZoneId.of("Asia/Shanghai")).isNotNull();
    }
}
