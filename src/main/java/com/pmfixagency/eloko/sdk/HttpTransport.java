package com.pmfixagency.eloko.sdk;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/** Transport HTTP injectable. Les tests fournissent une fausse implémentation. */
public interface HttpTransport {
    HttpResult exchange(String method, String url, Map<String, String> headers, byte[] body) throws IOException;
}

/** Transport JDK ({@code java.net.http}). Adapté aux serveurs JVM, pas à Android. */
final class JdkHttpTransport implements HttpTransport {
    private final HttpClient client;

    JdkHttpTransport(Duration timeout) {
        this.client = HttpClient.newBuilder().connectTimeout(timeout).build();
        this.timeout = timeout;
    }

    private final Duration timeout;

    @Override
    public HttpResult exchange(String method, String url, Map<String, String> headers, byte[] body) throws IOException {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url)).timeout(timeout);
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(method, HttpRequest.BodyPublishers.ofByteArray(body));
        }
        headers.forEach(builder::header);
        try {
            HttpResponse<byte[]> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            Map<String, String> responseHeaders = new LinkedHashMap<>();
            response.headers().map().forEach((key, values) -> {
                if (!values.isEmpty()) {
                    responseHeaders.put(key.toLowerCase(Locale.ROOT), values.get(0));
                }
            });
            return new HttpResult(response.statusCode(), responseHeaders, response.body());
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException(error);
        }
    }
}
