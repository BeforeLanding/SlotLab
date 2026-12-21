package dev.slotlab.notification.rabbit;

public class RabbitPublishException extends RuntimeException {

    public enum Reason {
        UNROUTABLE_RETURN,
        CONFIRM_NACK,
        CONFIRM_TIMEOUT,
        PUBLISH_FAILED
    }

    private final Reason reason;

    public RabbitPublishException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public RabbitPublishException(Reason reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
