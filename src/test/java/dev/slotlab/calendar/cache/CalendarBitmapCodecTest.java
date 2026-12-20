package dev.slotlab.calendar.cache;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.slotlab.booking.domain.CardAvailability;
import dev.slotlab.booking.domain.SlotWindow;
import dev.slotlab.calendar.service.CalendarService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CalendarBitmapCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final CalendarBitmapCodec codec = new CalendarBitmapCodec(objectMapper);

    @Test
    void ut07RoundTripsEmptyMultiCardBoundaryAndFullBitmapsPreservingSnapshotAt() throws Exception {
        LocalDate day = LocalDate.of(2027, 1, 6);
        Instant snapshotAt = Instant.parse("2027-01-06T01:02:03.456789Z");

        boolean[] boundary = new boolean[SlotWindow.SLOTS_PER_DAY];
        boundary[0] = true;
        boundary[4] = true;
        boundary[5] = true;
        boundary[23] = true;

        boolean[] allFree = new boolean[SlotWindow.SLOTS_PER_DAY];
        boolean[] allOccupied = new boolean[SlotWindow.SLOTS_PER_DAY];
        Arrays.fill(allOccupied, true);

        CalendarService.PoolCalendarView original = new CalendarService.PoolCalendarView(
                2L,
                day,
                snapshotAt,
                List.of(
                        new CardAvailability(21L, boundary),
                        new CardAvailability(22L, allFree),
                        new CardAvailability(23L, allOccupied)
                )
        );

        String encoded = codec.encode(original);
        JsonNode root = objectMapper.readTree(encoded);
        assertThat(root.get("poolId").asLong()).isEqualTo(2L);
        assertThat(root.get("day").asText()).isEqualTo("2027-01-06");
        assertThat(root.get("snapshotAt").asText()).isEqualTo(snapshotAt.toString());
        assertThat(root.get("cards").get(0).get("bitmap").asText()).isEqualTo("100011000000000000000001");
        assertThat(root.get("cards").get(1).get("bitmap").asText()).isEqualTo("000000000000000000000000");
        assertThat(root.get("cards").get(2).get("bitmap").asText()).isEqualTo("111111111111111111111111");

        CalendarService.PoolCalendarView decoded = codec.decodeAndValidate(encoded, new CalendarCacheKey(2L, day));
        assertThat(decoded.poolId()).isEqualTo(2L);
        assertThat(decoded.day()).isEqualTo(day);
        assertThat(decoded.snapshotAt()).isEqualTo(snapshotAt);
        assertThat(decoded.cards()).hasSize(3);
        assertThat(decoded.cards().get(0).cardId()).isEqualTo(21L);
        assertThat(decoded.cards().get(0).occupied()).containsExactly(boundary);
        assertThat(decoded.cards().get(1).occupied()).containsExactly(allFree);
        assertThat(decoded.cards().get(2).occupied()).containsExactly(allOccupied);
    }

    @Test
    void ut07RejectsCorruptAndKeyMismatchedPayloadsWithDecodeException() {
        CalendarCacheKey pool3Key = new CalendarCacheKey(3L, LocalDate.of(2027, 1, 6));
        String validEmptyBitmap = "0".repeat(SlotWindow.SLOTS_PER_DAY);

        // 1. Empty card list round-trips cleanly
        CalendarService.PoolCalendarView empty = new CalendarService.PoolCalendarView(
                3L, LocalDate.of(2027, 1, 6), Instant.parse("2027-01-06T01:00:00Z"), List.of()
        );
        assertThat(codec.decodeAndValidate(codec.encode(empty), pool3Key).cards()).isEmpty();

        // 2. Invalid day -> CalendarCacheDecodeException (not DateTimeParseException)
        String badDay = """
                {"poolId":3,"day":"not-a-date","snapshotAt":"2027-01-06T01:00:00Z","cards":[]}
                """;
        assertThatThrownBy(() -> codec.decodeAndValidate(badDay, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);

        // 3. Invalid snapshotAt -> CalendarCacheDecodeException
        String badSnapshot = """
                {"poolId":3,"day":"2027-01-06","snapshotAt":"not-an-instant","cards":[]}
                """;
        assertThatThrownBy(() -> codec.decodeAndValidate(badSnapshot, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);

        // 4. cards: [null] -> CalendarCacheDecodeException (not NullPointerException)
        String nullCardEntry = """
                {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[null]}
                """;
        assertThatThrownBy(() -> codec.decodeAndValidate(nullCardEntry, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);

        // 5. Key mismatch (requested Pool 3, payload is Pool 2) -> CalendarCacheDecodeException
        String wrongPool = """
                {"poolId":2,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":21,"bitmap":"%s"}]}
                """.formatted(validEmptyBitmap);
        assertThatThrownBy(() -> codec.decodeAndValidate(wrongPool, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);

        // 6. Duplicate or non-ascending card IDs -> CalendarCacheDecodeException
        String duplicateCards = """
                {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":31,"bitmap":"%s"},{"cardId":31,"bitmap":"%s"}]}
                """.formatted(validEmptyBitmap, validEmptyBitmap);
        assertThatThrownBy(() -> codec.decodeAndValidate(duplicateCards, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);

        String unsortedCards = """
                {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":32,"bitmap":"%s"},{"cardId":31,"bitmap":"%s"}]}
                """.formatted(validEmptyBitmap, validEmptyBitmap);
        assertThatThrownBy(() -> codec.decodeAndValidate(unsortedCards, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);

        // 7. Invalid bitmap length -> CalendarCacheDecodeException
        String badBitmap = """
                {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":31,"bitmap":"0101"}]}
                """;
        assertThatThrownBy(() -> codec.decodeAndValidate(badBitmap, pool3Key))
                .isInstanceOf(CalendarCacheDecodeException.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void ut07RedisCalendarCacheTreatsAllFourCorruptPayloadsAsMissRecordsDecodeErrorAndNeverCallsDelete() {
        AtomicReference<String> storedRaw = new AtomicReference<>();
        AtomicInteger deleteCalls = new AtomicInteger();

        ValueOperations<String, String> valueOps = (ValueOperations<String, String>) Proxy.newProxyInstance(
                ValueOperations.class.getClassLoader(),
                new Class<?>[]{ValueOperations.class},
                (proxy, method, args) -> {
                    if ("get".equals(method.getName())) {
                        return storedRaw.get();
                    }
                    throw new UnsupportedOperationException(method.getName());
                }
        );

        StringRedisTemplate stubTemplate = new StringRedisTemplate() {
            @Override
            public ValueOperations<String, String> opsForValue() {
                return valueOps;
            }

            @Override
            public Boolean delete(String key) {
                deleteCalls.incrementAndGet();
                return Boolean.TRUE;
            }
        };

        SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        RedisCalendarCache cache = new RedisCalendarCache(stubTemplate, codec, new CalendarCacheProperties(), metrics);
        CalendarCacheKey pool3Key = new CalendarCacheKey(3L, LocalDate.of(2027, 1, 6));
        String zeros = "0".repeat(SlotWindow.SLOTS_PER_DAY);

        List<String> corruptPayloads = List.of(
                """
                        {"poolId":3,"day":"2027-99-99","snapshotAt":"2027-01-06T01:00:00Z","cards":[]}
                        """,
                """
                        {"poolId":3,"day":"2027-01-06","snapshotAt":"bad-ts","cards":[]}
                        """,
                """
                        {"poolId":3,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[null]}
                        """,
                """
                        {"poolId":2,"day":"2027-01-06","snapshotAt":"2027-01-06T01:00:00Z","cards":[{"cardId":21,"bitmap":"%s"}]}
                        """.formatted(zeros)
        );

        for (String payload : corruptPayloads) {
            storedRaw.set(payload);
            CalendarCache.CacheReadResult res = cache.get(pool3Key);
            assertThat(res.status()).isEqualTo(CalendarCache.ReadStatus.MISS);
            assertThat(res.value()).isNull();
        }

        assertThat(deleteCalls.get()).isZero();
        assertThat(metrics.find("slotlab.calendar.cache.redis_errors").tag("op", "decode").counter().count())
                .isEqualTo(4.0);
    }
}
