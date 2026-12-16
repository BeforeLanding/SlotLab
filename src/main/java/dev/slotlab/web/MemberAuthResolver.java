package dev.slotlab.web;

import dev.slotlab.booking.domain.SlotLabDomainException;
import dev.slotlab.booking.mapper.BookingMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class MemberAuthResolver {

    private static final Pattern BEARER_PATTERN = Pattern.compile("^Bearer member-([1-9][0-9]{0,18})$");

    private final boolean demoFixtureEnabled;
    private final BookingMapper bookingMapper;

    public MemberAuthResolver(
            @Value("${slotlab.auth.demo-fixture-enabled:false}") boolean demoFixtureEnabled,
            BookingMapper bookingMapper
    ) {
        this.demoFixtureEnabled = demoFixtureEnabled;
        this.bookingMapper = bookingMapper;
    }

    public long resolveActiveMemberId(String authorizationHeader) {
        if (!demoFixtureEnabled) {
            throw new SlotLabDomainException(401, "UNAUTHORIZED", "Demo auth fixture is disabled");
        }
        long memberId = parseDemoBearerToken(authorizationHeader);
        Boolean enabled = bookingMapper.findMemberEnabled(memberId);
        if (!Boolean.TRUE.equals(enabled)) {
            throw SlotLabDomainException.forbidden("MEMBER_DISABLED", "Member is not active");
        }
        return memberId;
    }

    private static long parseDemoBearerToken(String authorizationHeader) {
        if (authorizationHeader == null) {
            throw new SlotLabDomainException(401, "UNAUTHORIZED", "Missing Authorization header");
        }
        Matcher matcher = BEARER_PATTERN.matcher(authorizationHeader);
        if (!matcher.matches()) {
            throw new SlotLabDomainException(401, "UNAUTHORIZED", "Invalid Bearer token");
        }
        try {
            return Long.parseLong(matcher.group(1));
        } catch (NumberFormatException ex) {
            throw new SlotLabDomainException(401, "UNAUTHORIZED", "Invalid member id in token");
        }
    }
}
