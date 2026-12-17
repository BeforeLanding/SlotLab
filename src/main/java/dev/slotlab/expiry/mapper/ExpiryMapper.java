package dev.slotlab.expiry.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.Instant;
import java.util.List;

@Mapper
public interface ExpiryMapper {

    List<ExpiryCandidate> findDueCandidates(
            @Param("cutoff") Instant cutoff,
            @Param("lastExp") Instant lastExp,
            @Param("lastId") Long lastId,
            @Param("limit") int limit
    );

    int insertExpiryFailure(
            @Param("reservationId") long reservationId,
            @Param("attempts") int attempts,
            @Param("retryAt") Instant retryAt,
            @Param("lastCode") String lastCode,
            @Param("updatedAt") Instant updatedAt
    );

    int updateExpiryFailure(
            @Param("reservationId") long reservationId,
            @Param("attempts") int attempts,
            @Param("retryAt") Instant retryAt,
            @Param("lastCode") String lastCode,
            @Param("updatedAt") Instant updatedAt
    );

    ExpiryBacklogSnapshot findBacklogSnapshot(@Param("now") Instant now);
}
