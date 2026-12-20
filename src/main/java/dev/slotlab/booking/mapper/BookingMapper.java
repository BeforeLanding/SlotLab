package dev.slotlab.booking.mapper;

import dev.slotlab.booking.domain.ReservationRecord;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

@Mapper
public interface BookingMapper {

    Boolean findMemberEnabled(@Param("userId") long userId);

    Boolean lockMemberEnabledForUpdate(@Param("userId") long userId);

    ReservationRecord findReservationByIdemKey(@Param("userId") long userId, @Param("idemKey") String idemKey);

    Long lockPoolDayForUpdate(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);

    boolean existsPoolDay(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);

    Long lockCardDayForUpdate(
            @Param("cardId") long cardId,
            @Param("serviceDay") LocalDate serviceDay,
            @Param("poolId") long poolId
    );

    List<Integer> listCardSlotsInRange(
            @Param("cardId") long cardId,
            @Param("serviceDay") LocalDate serviceDay,
            @Param("startSlot") int startSlot,
            @Param("endExclusive") int endExclusive
    );

    List<Integer> listMemberClaimedSlots(@Param("userId") long userId, @Param("serviceDay") LocalDate serviceDay);

    List<CardSlotRow> listPoolCardSlots(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);

    int insertReservation(ReservationInsertParam param);

    int batchInsertSlotClaims(@Param("claims") List<SlotClaimRow> claims);

    ReservationRecord findReservationById(@Param("id") long id);

    ReservationRoute findRouteById(@Param("id") long id);

    ReservationRecord lockReservationForUpdate(@Param("id") long id);

    int updateStatusToConfirmed(@Param("id") long id, @Param("userId") long userId, @Param("now") Instant now);

    int updateStatusToExpired(@Param("id") long id, @Param("now") Instant now);

    int updateStatusToCancelled(@Param("id") long id, @Param("userId") long userId, @Param("now") Instant now);

    int deleteSlotClaimsByReservationId(@Param("reservationId") long reservationId);

    ExpiryFailureRow lockExpiryFailureForUpdate(@Param("reservationId") long reservationId);

    int deleteExpiryFailure(@Param("reservationId") long reservationId);
}
