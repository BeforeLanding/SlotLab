package dev.slotlab.calendar.mapper;

import dev.slotlab.booking.mapper.CardSlotRow;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDate;
import java.util.List;

@Mapper
public interface CalendarMapper {

    boolean existsPoolDay(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);

    List<CardSlotRow> listPoolCardSlots(@Param("poolId") long poolId, @Param("serviceDay") LocalDate serviceDay);
}
