package com.pmfixagency.eloko.sdk;

import java.util.List;
import java.util.Map;

/** Instantané file + identité, rechargé au {@code start}. */
public record StoredSession(
        String anonymousId,
        String userId,
        Map<String, Object> traits,
        List<Map<String, Object>> events) {}
