package dev.slotlab.support;

import dev.slotlab.common.time.TimeProvider;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

@TestConfiguration
public class TestClockConfig {

    @Bean
    @Primary
    public MutableTimeProvider mutableTimeProvider() {
        return new MutableTimeProvider();
    }
}
