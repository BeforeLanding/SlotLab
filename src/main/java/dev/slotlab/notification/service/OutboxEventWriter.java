package dev.slotlab.notification.service;

import dev.slotlab.booking.domain.ReservationRecord;
import dev.slotlab.notification.domain.OutboxEventType;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.domain.OutboxPayloadCodec;
import dev.slotlab.notification.mapper.OutboxInsertParam;
import dev.slotlab.notification.mapper.OutboxMapper;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

@Component
public class OutboxEventWriter {

    private final OutboxMapper outboxMapper;
    private final OutboxPayloadCodec payloadCodec;

    public OutboxEventWriter(OutboxMapper outboxMapper, OutboxPayloadCodec payloadCodec) {
        this.outboxMapper = outboxMapper;
        this.payloadCodec = payloadCodec;
    }

    public int writeReservationConfirmed(ReservationRecord confirmed, Instant confirmedAt) {
        String eventId = UUID.randomUUID().toString();
        OutboxPayload payload = new OutboxPayload(
                eventId,
                OutboxEventType.RESERVATION_CONFIRMED,
                confirmed.id(),
                confirmed.userId(),
                confirmed.poolId(),
                confirmed.cardId(),
                confirmed.serviceDay(),
                confirmed.startSlot(),
                confirmed.nSlots(),
                confirmed.startAt(),
                confirmedAt
        );
        String payloadJson = payloadCodec.encode(payload);
        OutboxInsertParam param = new OutboxInsertParam(
                eventId,
                confirmed.id(),
                OutboxEventType.RESERVATION_CONFIRMED,
                payloadJson,
                confirmedAt
        );
        return outboxMapper.insert(param);
    }
}
