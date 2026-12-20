package dev.slotlab.calendar.cache;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration
@EnableConfigurationProperties(CalendarCacheProperties.class)
public class CalendarCacheConfiguration {

    @Bean
    @ConditionalOnProperty(prefix = "slotlab.calendar.cache", name = "enabled", havingValue = "true")
    public RedisCalendarCache redisCalendarCache(
            StringRedisTemplate redisTemplate,
            CalendarBitmapCodec codec,
            CalendarCacheProperties properties,
            MeterRegistry meterRegistry
    ) {
        return new RedisCalendarCache(redisTemplate, codec, properties, meterRegistry);
    }

    @Bean
    @ConditionalOnMissingBean(CalendarCache.class)
    public NoopCalendarCache noopCalendarCache() {
        return new NoopCalendarCache();
    }
}
