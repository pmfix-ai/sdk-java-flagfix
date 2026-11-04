package sn.pmfix.flagfix.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlagFixClientTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String FLAGS = """
            {
              "flags": [
                {"key": "new_checkout", "enabled": true, "value": null, "reason": "DEFAULT", "configurationVersion": 3},
                {"key": "checkout_color", "enabled": true, "value": "blue", "configurationVersion": 3,
                  "experiment": {"id": "exp-1", "variant": "blue", "inExperiment": true, "subjectType": "USER"}}
              ],
              "matchedSegments": [],
              "configurationVersion": 3
            }
            """;

    @Test
    void requiresKeys() {
        assertThrows(IllegalArgumentException.class, () -> FlagFixClient.builder().apiHost("https://api.flagfix.test").build());
    }

    @Test
    void flagsWithoutExposure() throws Exception {
        FakeTransport fake = fake();
        FlagFixClient client = client(fake, "server", "https://api.flagfix.test", Map.of());
        client.start();
        assertTrue(client.hasFeature("new_checkout"));
        assertEquals(true, client.getValue("new_checkout"));
        assertEquals("blue", client.getValue("checkout_color"));
        assertEquals(0, client.diagnostics().queueSize());
        assertTrue(fake.calls.get(0).url.contains("/api/v1/runtime/evaluate-all"));
        assertEquals("ff_development_server-sdk.secret", fake.calls.get(0).headers.get(FlagFixClient.SDK_HEADER));
    }

    @Test
    void publicModeAndLocalIngestPort() throws Exception {
        assertEquals("http://localhost:18081", FlagFixClient.resolveIngestHost("http://localhost:18080/", null));
        FakeTransport fake = fake();
        FlagFixClient client = client(fake, "client", "http://localhost:18080/", Map.of());
        client.start();
        assertTrue(fake.calls.get(0).url.endsWith("/api/v1/runtime/evaluate-public"));
        client.track("checkout_started", Map.of("productId", "p1"));
        client.flush(Duration.ofSeconds(1));
        Call ingest = events(fake).get(0);
        assertEquals("http://localhost:18081/api/v1/ingest/events", ingest.url);
        JsonNode event = ingest.body.get("events").get(0);
        assertEquals("track", event.get("kind").asText());
        assertEquals("flagfix-java", event.get("sdk").get("name").asText());
        assertTrue(event.get("anonymousId").asText().startsWith("$device:"));
    }

    @Test
    void identifyTrackAndUnchanged() throws Exception {
        FakeTransport fake = fake();
        FlagFixClient client = client(fake, "server", "https://api.flagfix.test", Map.of());
        client.start();
        assertTrue(client.identify("user_123", Map.of("plan", "pro")).queued());
        assertEquals("IDENTIFY_UNCHANGED", client.identify("user_123", Map.of("plan", "pro")).reason());
        client.track("checkout_started", Map.of("productId", "p1"));
        client.flush(Duration.ofSeconds(1));
        List<JsonNode> events = new ArrayList<>();
        for (Call call : events(fake)) {
            call.body.get("events").forEach(events::add);
        }
        assertEquals("$identify", events.get(0).get("name").asText());
        assertEquals("checkout_started", events.get(1).get("name").asText());
        assertEquals("user_123", events.get(1).get("userId").asText());
        assertEquals("p1", events.get(1).get("properties").get("productId").asText());
        Call evaluate = null;
        for (Call call : fake.calls) {
            if (call.url.contains("evaluate")) {
                evaluate = call;
            }
        }
        assertEquals("user_123", evaluate.body.get("targetingKey").asText());
        assertEquals("pro", evaluate.body.get("context").get("plan").asText());
    }

    @Test
    void experimentExposureDeduped() throws Exception {
        FakeTransport fake = fake();
        FlagFixClient client = client(fake, "server", "https://api.flagfix.test", Map.of());
        client.start();
        client.identify("user_123", Map.of());
        FlagFixClient.ExperimentView viewed = client.getExperimentFlag("checkout_color");
        assertEquals("blue", viewed.variant());
        assertTrue(viewed.exposure().queued());
        assertEquals("DUPLICATE_EXPOSURE", client.trackExperimentExposure("checkout_color", Map.of()).reason());
        assertEquals("NOT_IN_EXPERIMENT", client.trackExperimentExposure("new_checkout", Map.of()).reason());
        client.flush(Duration.ofSeconds(1));
        List<JsonNode> exposures = new ArrayList<>();
        for (Call call : events(fake)) {
            for (JsonNode event : call.body.get("events")) {
                if ("exposure".equals(event.get("kind").asText())) {
                    exposures.add(event);
                }
            }
        }
        assertEquals(1, exposures.size());
        assertEquals("exp-1", exposures.get(0).get("properties").get("experimentId").asText());
        assertEquals("checkout_color", exposures.get(0).get("properties").get("featureKey").asText());
        assertEquals("user_123", exposures.get(0).get("properties").get("subjectKey").asText());
    }

    @Test
    void etagAndIngestRetry() {
        FakeTransport fake = fake();
        fake.ingestStatus = 500;
        FlagFixClient client = client(fake, "server", "https://api.flagfix.test", Map.of());
        client.start();
        client.refreshFlags();
        int seen = 0;
        Call second = null;
        for (Call call : fake.calls) {
            if (call.url.contains("evaluate")) {
                seen++;
                if (seen == 2) {
                    second = call;
                }
            }
        }
        assertEquals("\"v3-abc\"", second.headers.get("If-None-Match"));
        assertTrue(client.hasFeature("new_checkout"));
        client.track("checkout_started", Map.of());
        FlagFixClient.FlushResult failed = client.flush(Duration.ofSeconds(1));
        assertEquals(1, failed.remaining());
        assertEquals("Ingest HTTP 500", client.diagnostics().lastError());
        fake.ingestStatus = 202;
        assertEquals(0, client.flush(Duration.ofSeconds(1)).remaining());
        assertEquals(1, client.diagnostics().accepted());
    }

    @Test
    void credentialsSuspendExport() {
        FakeTransport fake = fake();
        fake.ingestStatus = 401;
        FlagFixClient client = client(fake, "server", "https://api.flagfix.test", Map.of());
        client.start();
        client.track("checkout_started", Map.of());
        client.flush(Duration.ofSeconds(1));
        assertTrue(client.diagnostics().exportSuspended());
        fake.ingestStatus = 202;
        client.flush(Duration.ofSeconds(1));
        assertEquals(1, client.diagnostics().queueSize());
        client.resume();
        client.flush(Duration.ofSeconds(1));
        assertEquals(0, client.diagnostics().queueSize());
    }

    @Test
    void defaultFlagWhenServerOmitsIt() {
        FakeTransport fake = fake();
        FlagFixClient client = client(fake, "server", "https://api.flagfix.test", Map.of("beta_banner", false));
        assertFalse(client.hasFeature("beta_banner"));
        client.start();
        assertFalse(client.hasFeature("beta_banner"));
        assertFalse(client.hasFeature("missing", false));
    }

    @Test
    void offlineHoldsTheQueueUntilTheLinkReturns() {
        FakeTransport fake = fake();
        ManualConnectivity link = new ManualConnectivity(false);
        FlagFixClient client = FlagFixClient.builder()
                .sdkKey("sdk_test_secret")
                .apiHost("https://api.flagfix.test")
                .mode("server")
                .flushIntervalMs(0)
                .pollIntervalMs(0)
                .transport(fake)
                .connectivity(link)
                .build();
        client.start();
        assertTrue(client.track("checkout_started", Map.of()).queued());
        FlagFixClient.FlushResult held = client.flush(Duration.ofSeconds(1));
        assertEquals(0, held.flushed());
        assertEquals(1, held.remaining());
        assertTrue(fake.calls.stream().noneMatch(call -> call.url().endsWith("/events")));
        link.setOnline(true);
        assertEquals(0, client.flush(Duration.ofSeconds(1)).remaining());
        assertTrue(fake.calls.stream().anyMatch(call -> call.url().endsWith("/events")));
    }

    @Test
    void fileStorageRestoresIdentityAndPendingEvents() throws Exception {
        java.nio.file.Path file = java.nio.file.Files.createTempFile("flagfix", ".json");
        java.nio.file.Files.deleteIfExists(file);
        FakeTransport fake = fake();
        fake.ingestStatus = 500;
        FlagFixClient first = FlagFixClient.builder()
                .sdkKey("sdk_test_secret")
                .apiHost("https://api.flagfix.test")
                .mode("server")
                .flushIntervalMs(0)
                .pollIntervalMs(0)
                .transport(fake)
                .sessionStore(new FileSessionStore(file))
                .build();
        first.start();
        assertTrue(first.identify("user_9", Map.of("plan", "pro")).queued());
        assertTrue(first.track("checkout_started", Map.of()).queued());
        assertTrue(first.flush(Duration.ofSeconds(1)).remaining() > 0);

        FakeTransport secondFake = fake();
        FlagFixClient second = FlagFixClient.builder()
                .sdkKey("sdk_test_secret")
                .apiHost("https://api.flagfix.test")
                .mode("server")
                .flushIntervalMs(0)
                .pollIntervalMs(0)
                .transport(secondFake)
                .sessionStore(new FileSessionStore(file))
                .build();
        second.start();
        assertEquals(2, second.diagnostics().queueSize());
        assertEquals(0, second.flush(Duration.ofSeconds(1)).remaining());
        boolean sawIdentify = false;
        boolean sawTrack = false;
        for (Call call : secondFake.calls) {
            if (!call.url().endsWith("/events") || call.body() == null) {
                continue;
            }
            for (JsonNode event : call.body().path("events")) {
                if ("$identify".equals(event.path("name").asText())) {
                    sawIdentify = true;
                }
                if ("checkout_started".equals(event.path("name").asText())) {
                    sawTrack = true;
                }
                assertEquals("user_9", event.path("userId").asText());
            }
        }
        assertTrue(sawIdentify);
        assertTrue(sawTrack);
    }

    private static FakeTransport fake() {
        FakeTransport fake = new FakeTransport();
        fake.flagBody = FLAGS.getBytes(StandardCharsets.UTF_8);
        fake.flagHeaders = Map.of("etag", "\"v3-abc\"");
        return fake;
    }

    private static FlagFixClient client(FakeTransport fake, String mode, String host, Map<String, Object> defaults) {
        return FlagFixClient.builder()
                .sdkKey("ff_development_server-sdk.secret")
                .apiHost(host)
                .mode(mode)
                .flushIntervalMs(0)
                .pollIntervalMs(0)
                .transport(fake)
                .defaultFlags(defaults)
                .build();
    }

    private static List<Call> events(FakeTransport fake) {
        List<Call> calls = new ArrayList<>();
        for (Call call : fake.calls) {
            if (call.url.endsWith("/events")) {
                calls.add(call);
            }
        }
        return calls;
    }

    private static final class FakeTransport implements HttpTransport {
        final List<Call> calls = new ArrayList<>();
        byte[] flagBody = new byte[0];
        Map<String, String> flagHeaders = Map.of();
        int flagStatus = 200;
        int ingestStatus = 202;
        boolean seenEtag;

        @Override
        public HttpResult exchange(String method, String url, Map<String, String> headers, byte[] body) {
            JsonNode decoded = null;
            try {
                if (body != null && body.length > 0) {
                    decoded = JSON.readTree(body);
                }
            } catch (IOException error) {
                throw new IllegalStateException(error);
            }
            calls.add(new Call(url, new LinkedHashMap<>(headers), decoded));
            if (url.endsWith("/events")) {
                String payload;
                if (ingestStatus == 202) {
                    StringBuilder ids = new StringBuilder();
                    for (JsonNode event : decoded.withArray("events")) {
                        if (!ids.isEmpty()) {
                            ids.append(',');
                        }
                        ids.append('"').append(event.get("eventId").asText()).append('"');
                    }
                    payload = "{\"acceptedIds\":[" + ids + "],\"duplicateIds\":[],\"rejected\":[]}";
                } else {
                    payload = "{\"acceptedIds\":[],\"duplicateIds\":[],\"rejected\":[]}";
                }
                return new HttpResult(ingestStatus, Map.of(), payload.getBytes(StandardCharsets.UTF_8));
            }
            if (seenEtag && headers.containsKey("If-None-Match")) {
                return new HttpResult(304, Map.of("etag", headers.get("If-None-Match")), new byte[0]);
            }
            seenEtag = true;
            return new HttpResult(flagStatus, flagHeaders, flagBody);
        }
    }

    private record Call(String url, Map<String, String> headers, JsonNode body) {}
}
