package dev.slotlab.notification.service;

import dev.slotlab.booking.domain.SlotWindow;
import dev.slotlab.common.time.TimeProvider;
import dev.slotlab.notification.domain.AuthoritativeNotificationFact;
import dev.slotlab.notification.domain.InvalidNotificationFactException;
import dev.slotlab.notification.domain.OutboxPayload;
import dev.slotlab.notification.mapper.NotificationMapper;
import dev.slotlab.notification.mapper.UserNotificationInsertParam;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

@Service
public class NotificationConsumerService {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumerService.class);

    public static final String CONSUMER_GROUP = "in_app_notification";
    private static final DateTimeFormatter HH_MM = DateTimeFormatter.ofPattern("HH:mm");

    private final NotificationMapper notificationMapper;
    private final UserNotificationWriter userNotificationWriter;
    private final TimeProvider timeProvider;
    private final TransactionTemplate consumerTx;

    private final Counter processedCounter;
    private final Counter duplicateCounter;
    private final Counter errorCounter;

    public NotificationConsumerService(
            NotificationMapper notificationMapper,
            UserNotificationWriter userNotificationWriter,
            TimeProvider timeProvider,
            PlatformTransactionManager transactionManager,
            MeterRegistry meterRegistry
    ) {
        this.notificationMapper = notificationMapper;
        this.userNotificationWriter = userNotificationWriter;
        this.timeProvider = timeProvider;

        this.consumerTx = new TransactionTemplate(transactionManager);
        this.consumerTx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.consumerTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);

        this.processedCounter = Counter.builder("slotlab.notification.consume")
                .tag("outcome", "processed")
                .register(meterRegistry);
        this.duplicateCounter = Counter.builder("slotlab.notification.consume")
                .tag("outcome", "duplicate")
                .register(meterRegistry);
        this.errorCounter = Counter.builder("slotlab.notification.consume")
                .tag("outcome", "error")
                .register(meterRegistry);
    }

    /**
     * Executes idempotent consumption in an independent local READ COMMITTED transaction:
     * 1) Plain INSERT into inbox_processed (no INSERT IGNORE);
     * 2) Plain INSERT into user_notification in the same transaction.
     * Only a primary-key duplicate on inbox_processed rolls back and maps to DUPLICATE_IGNORED outside the TX;
     * all other errors roll back both tables and propagate.
     */
    public ConsumeOutcome consume(OutboxPayload payload) {
        if (payload == null) {
            errorCounter.increment();
            throw new IllegalArgumentException("OutboxPayload must not be null");
        }
        try {
            consumerTx.executeWithoutResult(status -> {
                Instant now = timeProvider.now();
                int inboxInserted;
                try {
                    inboxInserted = notificationMapper.insertInboxProcessed(CONSUMER_GROUP, payload.eventId(), now);
                } catch (DuplicateKeyException ex) {
                    if (isInboxPrimaryKeyDuplicate(ex)) {
                        throw new InboxDuplicateRollbackSignal(payload.eventId());
                    }
                    throw ex;
                }
                if (inboxInserted != 1) {
                    throw new IllegalStateException("Expected 1 inbox_processed row inserted, got " + inboxInserted);
                }

                // Authoritative DB fact verification inside the same consumer TX (does NOT require CONFIRMED or SENT)
                AuthoritativeNotificationFact fact = notificationMapper.findAuthoritativeFactByEventId(payload.eventId());
                verifyAuthoritativeFact(payload, fact);

                UserNotificationInsertParam notifParam = new UserNotificationInsertParam(
                        fact.userId(),
                        fact.reservationId(),
                        fact.eventId(),
                        fact.eventType(),
                        buildTitle(payload),
                        buildFactualHistoricalBody(payload),
                        now
                );
                int notifInserted = userNotificationWriter.insert(notifParam);
                if (notifInserted != 1) {
                    throw new IllegalStateException("Expected 1 user_notification row inserted, got " + notifInserted);
                }
            });

            processedCounter.increment();
            log.info("notification.consume eventId={} reservationId={} outcome=processed",
                    payload.eventId(), payload.reservationId());
            return ConsumeOutcome.PROCESSED;
        } catch (InboxDuplicateRollbackSignal dup) {
            duplicateCounter.increment();
            log.info("notification.consume eventId={} reservationId={} outcome=duplicate",
                    payload.eventId(), payload.reservationId());
            return ConsumeOutcome.DUPLICATE_IGNORED;
        } catch (RuntimeException ex) {
            errorCounter.increment();
            log.warn("notification.consume eventId={} reservationId={} outcome=error type={}",
                    payload.eventId(), payload.reservationId(), ex.getClass().getSimpleName());
            throw ex;
        }
    }

    private static void verifyAuthoritativeFact(OutboxPayload payload, AuthoritativeNotificationFact fact) {
        if (fact == null) {
            throw new InvalidNotificationFactException("No matching outbox_event and reservation for eventId");
        }
        if (!Objects.equals(fact.eventId(), payload.eventId())
                || !Objects.equals(fact.eventType(), payload.eventType().name())
                || fact.reservationId() != payload.reservationId()) {
            throw new InvalidNotificationFactException("Outbox event identity mismatch");
        }
        if (fact.userId() != payload.userId()
                || fact.poolId() != payload.poolId()
                || fact.cardId() != payload.cardId()) {
            throw new InvalidNotificationFactException("Reservation ownership or resource mismatch");
        }
        if (!Objects.equals(fact.serviceDay(), payload.serviceDay())
                || fact.startSlot() != payload.startSlot()
                || fact.nSlots() != payload.nSlots()
                || !Objects.equals(fact.startAt(), payload.startAt())) {
            throw new InvalidNotificationFactException("Reservation slot window mismatch");
        }
        if (fact.confirmedAt() == null || !Objects.equals(fact.confirmedAt(), payload.confirmedAt())) {
            throw new InvalidNotificationFactException("Reservation confirmation timestamp mismatch");
        }
    }

    private static String buildTitle(OutboxPayload payload) {
        return "Reservation Confirmed";
    }

    /**
     * Expresses the historical confirmation fact (including confirmedAt) so that even if a reservation
     * is later cancelled before delivery completes, the notification never misleads the member.
     */
    static String buildFactualHistoricalBody(OutboxPayload payload) {
        LocalTime startLocal = SlotWindow.OPEN_TIME.plusMinutes((long) payload.startSlot() * SlotWindow.SLOT_MINUTES);
        LocalTime endLocal = startLocal.plusMinutes((long) payload.nSlots() * SlotWindow.SLOT_MINUTES);
        return "Reservation #" + payload.reservationId()
                + " was confirmed at " + payload.confirmedAt()
                + " (Pool " + payload.poolId()
                + ", Card " + payload.cardId()
                + ", " + payload.serviceDay()
                + " " + startLocal.format(HH_MM) + "-" + endLocal.format(HH_MM) + " +08:00).";
    }

    private static boolean isInboxPrimaryKeyDuplicate(DuplicateKeyException ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx && sqlEx.getErrorCode() == 1062) {
                String msg = sqlEx.getMessage();
                if (msg != null && (msg.contains("inbox_processed.PRIMARY") || msg.contains("for key 'PRIMARY'"))) {
                    return true;
                }
            }
            cur = cur.getCause();
        }
        String topMsg = ex.getMessage();
        return topMsg != null && (topMsg.contains("inbox_processed.PRIMARY") || topMsg.contains("for key 'PRIMARY'"));
    }

    public enum ConsumeOutcome {
        PROCESSED,
        DUPLICATE_IGNORED
    }

    private static final class InboxDuplicateRollbackSignal extends RuntimeException {
        InboxDuplicateRollbackSignal(String eventId) {
            super("Duplicate inbox event " + eventId, null, false, false);
        }
    }
}
