package com.pmfixagency.eloko.sdk;

import java.util.Map;

public record HttpResult(int status, Map<String, String> headers, byte[] body) {}
