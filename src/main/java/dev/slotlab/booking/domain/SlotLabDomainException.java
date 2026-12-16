package dev.slotlab.booking.domain;

public class SlotLabDomainException extends RuntimeException {

    private final int httpStatus;
    private final String code;

    public SlotLabDomainException(int httpStatus, String code, String message) {
        super(message);
        this.httpStatus = httpStatus;
        this.code = code;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public String code() {
        return code;
    }

    public static SlotLabDomainException badRequest(String code, String message) {
        return new SlotLabDomainException(400, code, message);
    }

    public static SlotLabDomainException unprocessable(String code, String message) {
        return new SlotLabDomainException(422, code, message);
    }

    public static SlotLabDomainException conflict(String code, String message) {
        return new SlotLabDomainException(409, code, message);
    }

    public static SlotLabDomainException forbidden(String code, String message) {
        return new SlotLabDomainException(403, code, message);
    }

    public static SlotLabDomainException notFound(String code, String message) {
        return new SlotLabDomainException(404, code, message);
    }

    public static SlotLabDomainException serviceUnavailable(String code, String message) {
        return new SlotLabDomainException(503, code, message);
    }
}
