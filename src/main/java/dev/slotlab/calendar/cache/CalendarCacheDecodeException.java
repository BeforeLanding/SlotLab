package dev.slotlab.calendar.cache;

public class CalendarCacheDecodeException extends RuntimeException {

    public CalendarCacheDecodeException(String message) {
        super(message);
    }

    public CalendarCacheDecodeException(String message, Throwable cause) {
        super(message, cause);
    }
}
