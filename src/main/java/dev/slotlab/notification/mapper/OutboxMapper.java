package dev.slotlab.notification.mapper;

import dev.slotlab.notification.domain.OutboxEventRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.Instant;
import java.util.List;

@Mapper
public interface OutboxMapper {

    int insert(OutboxInsertParam param);

    OutboxEventRecord findByReservationAndType(
            @Param("reservationId") long reservationId,
            @Param("eventType") OutboxEventType eventType
    );

    OutboxEventRecord findById(@Param("id") long id);

    List<OutboxEventRecord> lockExpiredClaimedForUpdateSkipLocked(
            @Param("now") Instant now,
            @Param("limit") int limit
    );

    List<OutboxEventRecord> lockDuePendingForUpdateSkipLocked(
            @Param("now") Instant now,
            @Param("limit") int limit
    );

    int claimPendingRow(
            @Param("id") long id,
            @Param("leaseToken") String leaseToken,
            @Param("claimedBy") String claimedBy,
            @Param("leaseUntil") Instant leaseUntil,
            @Param("now") Instant now
    );

    int reclaimExpiredRow(
            @Param("id") long id,
            @Param("expectedLeaseToken") String expectedLeaseToken,
            @Param("leaseToken") String leaseToken,
            @Param("claimedBy") String claimedBy,
            @Param("leaseUntil") Instant leaseUntil,
            @Param("now") Instant now
    );

    int markSent(
            @Param("id") long id,
            @Param("leaseToken") String leaseToken,
            @Param("now") Instant now
    );

    int markFailedForRetry(
            @Param("id") long id,
            @Param("leaseToken") String leaseToken,
            @Param("nextAttemptAt") Instant nextAttemptAt,
            @Param("lastError") String lastError,
            @Param("now") Instant now
    );

    int markDead(
            @Param("id") long id,
            @Param("leaseToken") String leaseToken,
            @Param("lastError") String lastError,
            @Param("now") Instant now
    );

    int replayDeadEvent(
            @Param("id") long id,
            @Param("now") Instant now
    );

    OutboxBacklogSnapshot queryBacklogSnapshot(@Param("now") Instant now);
}
