package dev.slotlab.web;

import dev.slotlab.booking.domain.SlotLabDomainException;
import org.springframework.stereotype.Component;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Component
public class MemberAuthResolver {

    private static final Pattern BEARER_PATTERN = Pattern.compile("^Bearer member-([1-9][0-9]{0,18})$");

    public long resolveMemberId(String authorizationHeader) {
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
