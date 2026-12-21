package dev.slotlab.notification.mapper;

import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface OutboxMapper {

    int insert(OutboxInsertParam param);

    OutboxEventRecord findByReservationAndType(
            @Param("reservationId") long reservationId,
            @Param("eventType") OutboxEventType eventType
    );

    OutboxEventRecord findById(@Param("id") long id);
}
