package dev.slotlab.booking;

import dev.slotlab.booking.domain.IdempotencyKey;
import dev.slotlab.booking.mapper.BookingMapper;
import dev.slotlab.booking.mapper.SlotClaimRow;
import dev.slotlab.booking.service.BookingService;
import dev.slotlab.booking.service.SlotClaimWriter;
import dev.slotlab.support.MutableTimeProvider;
import dev.slotlab.support.MySqlIntegrationTestBase;
import dev.slotlab.support.TestClockConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

@SpringBootTest
@Import(TestClockConfig.class)
class BookingHoldRollbackIT extends MySqlIntegrationTestBase {

    @Autowired
    private BookingService bookingService;

    @Autowired
    private BookingMapper bookingMapper;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MutableTimeProvider clock;

    @MockitoSpyBean
    private SlotClaimWriter slotClaimWriter;

    @BeforeEach
    void setUp() {
        reset(slotClaimWriter);
        clock.set(MutableTimeProvider.DEFAULT_TEST_TIME);
        resetAndSeedDefaultFixture(jdbc);
    }

    @Test
    void t05RollsBackReservationAndFirstSlotWhenSecondSlotInsertFails() {
        doAnswer(invocation -> {
            List<SlotClaimRow> claims = invocation.getArgument(0);
            assertThat(claims).hasSize(2);
            int firstInserted = bookingMapper.batchInsertSlotClaims(List.of(claims.get(0)));
            assertThat(firstInserted).isEqualTo(1);
            throw new RuntimeException("Simulated failure on second slot insert");
        }).when(slotClaimWriter).insertAll(anyList());

        assertThatThrownBy(() -> bookingService.hold(
                101L,
                IdempotencyKey.of("t05-fail-second-slot"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        )).isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Simulated failure on second slot insert");

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isZero();
    }

    @Test
    void t05RollsBackWhenAffectedSlotClaimRowCountDoesNotMatchRequestedSlots() {
        doAnswer(invocation -> {
            List<SlotClaimRow> claims = invocation.getArgument(0);
            return bookingMapper.batchInsertSlotClaims(List.of(claims.get(0)));
        }).when(slotClaimWriter).insertAll(anyList());

        assertThatThrownBy(() -> bookingService.hold(
                101L,
                IdempotencyKey.of("t05-short-count"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        )).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected 2 slot_claim rows inserted, got 1");

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM reservation", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim", Integer.class)).isZero();
    }

    @Test
    void t05CancelRollsBackStatusAndRetainsSlotsWhenDeleteFails() {
        BookingService.HoldResult created = bookingService.hold(
                101L,
                IdempotencyKey.of("t05-cancel-ex"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        );
        long resId = created.reservation().id();

        doThrow(new RuntimeException("Simulated delete failure"))
                .when(slotClaimWriter).deleteByReservationId(resId);

        assertThatThrownBy(() -> bookingService.cancel(101L, resId))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Simulated delete failure");

        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resId))
                .isEqualTo("HELD");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resId))
                .isEqualTo(2);
    }

    @Test
    void t05CancelRollsBackWhenDeletedSlotCountDoesNotMatchReservationSlots() {
        BookingService.HoldResult created = bookingService.hold(
                101L,
                IdempotencyKey.of("t05-cancel-short"),
                new BookingService.HoldRequest(2L, "2027-01-06T10:00:00+08:00", 60)
        );
        long resId = created.reservation().id();
        bookingService.confirm(101L, resId);

        doReturn(1).when(slotClaimWriter).deleteByReservationId(anyLong());

        assertThatThrownBy(() -> bookingService.cancel(101L, resId))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Expected 2 slot_claim rows deleted on cancel, got 1");

        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE id = ?", String.class, resId))
                .isEqualTo("CONFIRMED");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM slot_claim WHERE reservation_id = ?", Integer.class, resId))
                .isEqualTo(2);
    }
}
