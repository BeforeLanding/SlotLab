package dev.slotlab.booking.mapper;

import dev.slotlab.booking.domain.ReservationRecord;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDate;
import java.util.List;

@Mapper
public interface BookingMapper {

    Boolean lockMemberEnabledForUpdate(@Param("userId") long userId);

    ReservationRecord findReservationByIdemKey(@Param("userId") long userId, @Param("idemKey") String idemKey);

    Long lockPoolDayForUpdate(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);

    List<Integer> listMemberClaimedSlots(@Param("userId") long userId, @Param("serviceDay") LocalDate serviceDay);

    List<CardSlotRow> listPoolCardSlots(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);

    int insertReservation(ReservationInsertParam param);

    int batchInsertSlotClaims(@Param("claims") List<SlotClaimRow> claims);

    ReservationRecord findReservationById(@Param("id") long id);
}
