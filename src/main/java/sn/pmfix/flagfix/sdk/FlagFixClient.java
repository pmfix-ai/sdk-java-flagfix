package sn.pmfix.flagfix.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Client JVM FlagFix. {@code mode=server} appelle evaluate-all, {@code client} evaluate-public.
 * {@code sessionStore} persiste la file et l'identité. {@code connectivity} bloque l'envoi hors ligne.
 */
public final class FlagFixClient implements AutoCloseable {
    static final String SDK_NAME = "flagfix-java";
    static final String SDK_VERSION = "0.1.0";
    static final String SDK_HEADER = "X-FlagFix-Sdk-Key";
    private static final int MAX_QUEUE = 1000;
    private static final int MAX_BATCH_BYTES = 256 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter ISO = DateTimeFormatter.ISO_INSTANT;

    private final String sdkKey;
    private final String apiHost;
    private final String mode;
    private final String ingestHost;
    private final int maxEvents;
    private final HttpTransport transport;
    private final SessionStore sessionStore;
    private final Connectivity connectivity;
    private final int flushIntervalMs;
    private final int pollIntervalMs;
    private final Map<String, Object> defaults;

    private final ReentrantLock lock = new ReentrantLock();
    private final ReentrantLock flushLock = new ReentrantLock();
    private final List<Consumer<Map<String, Flag>>> listeners = new CopyOnWriteArrayList<>();

    private String anonymousId = "$device:" + UUID.randomUUID();
    private String userId;
    private final Map<String, Object> traits = new LinkedHashMap<>();
    private final Map<String, Flag> flags = new LinkedHashMap<>();
    private long version;
    private String etag;
    private final List<Map<String, Object>> queue = new ArrayList<>();
    private long sequence;
    private final String sourceId = "src_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private boolean started;
    private boolean shuttingDown;
    private boolean suspended;
    private boolean online = true;
    private long generation;
    private final java.util.Set<String> exposureSeen = new java.util.HashSet<>();
    private int accepted;
    private int duplicates;
    private int rejected;
    private String lastError;
    private ScheduledExecutorService executor;
    private final List<ScheduledFuture<?>> tasks = new ArrayList<>();

    private FlagFixClient(Builder builder) {
        if (builder.sdkKey == null || builder.sdkKey.isBlank()) {
            throw new IllegalArgumentException("sdkKey is required");
        }
        if (builder.apiHost == null || builder.apiHost.isBlank()) {
            throw new IllegalArgumentException("apiHost is required");
        }
        if (!"server".equals(builder.mode) && !"client".equals(builder.mode)) {
            throw new IllegalArgumentException("mode must be server or client");
        }
        this.sdkKey = builder.sdkKey;
        this.apiHost = strip(builder.apiHost);
        this.mode = builder.mode;
        this.ingestHost = resolveIngestHost(builder.apiHost, builder.ingestHost);
        this.maxEvents = builder.maxEvents;
        this.transport = builder.transport != null
                ? builder.transport
                : new JdkHttpTransport(builder.timeout);
        this.sessionStore = builder.sessionStore != null ? builder.sessionStore : new MemorySessionStore();
        this.connectivity = builder.connectivity != null ? builder.connectivity : new AlwaysOnline();
        this.online = this.connectivity.isOnline();
        this.flushIntervalMs = builder.flushIntervalMs == null ? 5_000 : builder.flushIntervalMs;
        if (builder.pollIntervalMs == null) {
            this.pollIntervalMs = "client".equals(builder.mode) ? 30_000 : 0;
        } else {
            this.pollIntervalMs = builder.pollIntervalMs;
        }
        this.defaults = new LinkedHashMap<>(builder.defaultFlags);
        applyDefaults();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static FlagFixClient forServer(String serverKey, String apiHost) {
        return builder().sdkKey(serverKey).apiHost(apiHost).mode("server").build();
    }

    public static FlagFixClient forClient(String clientKey, String apiHost) {
        return builder().sdkKey(clientKey).apiHost(apiHost).mode("client").build();
    }

    public void start() {
        lock.lock();
        try {
            if (shuttingDown) {
                throw new IllegalStateException("SHUTTING_DOWN");
            }
            if (started) {
                return;
            }
        } finally {
            lock.unlock();
        }
        StoredSession stored = sessionStore.load();
        if (stored != null && stored.anonymousId() != null && !stored.anonymousId().isBlank()) {
            lock.lock();
            try {
                anonymousId = stored.anonymousId();
                userId = stored.userId();
                traits.clear();
                if (stored.traits() != null) {
                    traits.putAll(stored.traits());
                }
                queue.clear();
                if (stored.events() != null) {
                    queue.addAll(stored.events());
                }
            } finally {
                lock.unlock();
            }
        }
        connectivity.observe(this::setOnline);
        refreshFlags();
        lock.lock();
        try {
            started = true;
            armTimers();
        } finally {
            lock.unlock();
        }
    }

    public void setOnline(boolean online) {
        boolean was;
        lock.lock();
        try {
            was = this.online;
            this.online = online;
        } finally {
            lock.unlock();
        }
        if (online && !was) {
            flush(Duration.ofSeconds(5));
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    public FlushResult shutdown() {
        List<ScheduledFuture<?>> pending;
        lock.lock();
        try {
            shuttingDown = true;
            pending = List.copyOf(tasks);
            tasks.clear();
        } finally {
            lock.unlock();
        }
        for (ScheduledFuture<?> task : pending) {
            task.cancel(false);
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        FlushResult result = flush(Duration.ofSeconds(5));
        lock.lock();
        try {
            started = false;
        } finally {
            lock.unlock();
        }
        return result;
    }

    public TrackReceipt identify(String userId, Map<String, Object> traits) {
        Map<String, Object> incoming = traits == null ? Map.of() : new LinkedHashMap<>(traits);
        lock.lock();
        try {
            Map<String, Object> next = new LinkedHashMap<>(this.traits);
            next.putAll(incoming);
            if (userId.equals(this.userId) && JSON.valueToTree(this.traits).equals(JSON.valueToTree(next))) {
                return new TrackReceipt("", false, "IDENTIFY_UNCHANGED");
            }
            this.userId = userId;
            this.traits.clear();
            this.traits.putAll(next);
            exposureSeen.clear();
            applyDefaults();
            generation++;
        } finally {
            lock.unlock();
        }
        refreshFlags();
        return capture("identify", "$identify", incoming, null);
    }

    public void bindUser(String userId, Map<String, Object> traits) {
        boolean running;
        lock.lock();
        try {
            this.userId = userId;
            if (traits != null) {
                this.traits.putAll(traits);
            }
            exposureSeen.clear();
            applyDefaults();
            generation++;
            running = started;
        } finally {
            lock.unlock();
        }
        if (running) {
            refreshFlags();
        }
    }

    public void setTraits(Map<String, Object> traits) {
        boolean running;
        lock.lock();
        try {
            this.traits.putAll(traits);
            applyDefaults();
            generation++;
            running = started;
        } finally {
            lock.unlock();
        }
        if (running) {
            refreshFlags();
        }
    }

    public void setTrait(String key, Object value) {
        setTraits(Map.of(key, value));
    }

    public void reset() {
        boolean running;
        lock.lock();
        try {
            anonymousId = "$device:" + UUID.randomUUID();
            userId = null;
            traits.clear();
            exposureSeen.clear();
            applyDefaults();
            generation++;
            running = started;
        } finally {
            lock.unlock();
        }
        if (running) {
            refreshFlags();
        }
    }

    public TrackReceipt track(String name, Map<String, Object> properties) {
        return capture("track", name, properties == null ? Map.of() : new LinkedHashMap<>(properties), null);
    }

    public TrackReceipt trackExposure(String key, Map<String, Object> details) {
        return emitExposure(key, details == null ? Map.of() : new LinkedHashMap<>(details), false);
    }

    public TrackReceipt trackExperimentExposure(String key, Map<String, Object> details) {
        Flag flag = getFlag(key);
        if (flag == null || flag.experiment() == null || !flag.experiment().inExperiment() || flag.experiment().id() == null) {
            return new TrackReceipt("", false, "NOT_IN_EXPERIMENT");
        }
        return emitExposure(key, details == null ? Map.of() : new LinkedHashMap<>(details), true);
    }

    public ExperimentView getExperimentFlag(String key) {
        return getExperimentFlag(key, null, false);
    }

    public ExperimentView getExperimentFlag(String key, Object fallback) {
        return getExperimentFlag(key, fallback, true);
    }

    private ExperimentView getExperimentFlag(String key, Object fallback, boolean hasFallback) {
        Flag flag = getFlag(key);
        if (flag == null) {
            flag = new Flag(key, false, null, null, null, 0, null);
        }
        Object value = hasFallback ? getValue(key, fallback) : getValue(key);
        TrackReceipt exposure;
        Experiment experiment = flag.experiment();
        if (experiment != null && experiment.inExperiment() && experiment.id() != null && !experiment.id().isBlank()) {
            exposure = emitExposure(key, Map.of(), true);
        } else {
            exposure = new TrackReceipt("", false, "NOT_IN_EXPERIMENT");
        }
        String variant = flag.variant();
        if ((variant == null || variant.isBlank()) && experiment != null) {
            variant = experiment.variant();
        }
        return new ExperimentView(flag, value, flag.enabled(), variant, experiment, exposure);
    }

    public boolean hasFeature(String key) {
        return hasFeature(key, null, false);
    }

    public boolean hasFeature(String key, boolean fallback) {
        return hasFeature(key, fallback, true);
    }

    private boolean hasFeature(String key, Boolean fallback, boolean hasFallback) {
        lock.lock();
        try {
            Flag flag = flags.get(key);
            if (flag != null) {
                return flag.enabled();
            }
            if (hasFallback) {
                return Boolean.TRUE.equals(fallback);
            }
            if (!defaults.containsKey(key)) {
                return false;
            }
            Object value = defaults.get(key);
            return value instanceof Boolean bool ? bool : value != null;
        } finally {
            lock.unlock();
        }
    }

    public Object getValue(String key) {
        return getValue(key, null, false);
    }

    public Object getValue(String key, Object fallback) {
        return getValue(key, fallback, true);
    }

    private Object getValue(String key, Object fallback, boolean hasFallback) {
        lock.lock();
        try {
            Flag flag = flags.get(key);
            if (flag != null) {
                return flag.value() != null ? flag.value() : flag.enabled();
            }
            if (hasFallback) {
                return fallback;
            }
            return defaults.get(key);
        } finally {
            lock.unlock();
        }
    }

    public Flag getFlag(String key) {
        lock.lock();
        try {
            return flags.get(key);
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Flag> getAllFlags() {
        lock.lock();
        try {
            return new LinkedHashMap<>(flags);
        } finally {
            lock.unlock();
        }
    }

    public void refreshFlags() {
        long seenGeneration;
        String seenEtag;
        byte[] payload;
        String url;
        lock.lock();
        try {
            seenGeneration = generation;
            seenEtag = etag;
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("targetingKey", userId != null ? userId : anonymousId);
            body.put("context", evaluationContext());
            payload = JSON.writeValueAsBytes(body);
            String path = "server".equals(mode) ? "/api/v1/runtime/evaluate-all" : "/api/v1/runtime/evaluate-public";
            url = apiHost + path;
        } catch (IOException error) {
            lastError = error.getMessage();
            return;
        } finally {
            lock.unlock();
        }
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(SDK_HEADER, sdkKey);
        headers.put("Content-Type", "application/json");
        if (seenEtag != null) {
            headers.put("If-None-Match", seenEtag);
        }
        HttpResult response;
        try {
            response = transport.exchange("POST", url, headers, payload);
        } catch (IOException error) {
            fail(error.getMessage());
            return;
        }
        if (response.status() == 304) {
            lock.lock();
            try {
                if (seenGeneration == generation) {
                    lastError = null;
                }
            } finally {
                lock.unlock();
            }
            return;
        }
        if (response.status() < 200 || response.status() >= 300) {
            fail("Flags HTTP " + response.status());
            return;
        }
        JsonNode root;
        try {
            root = JSON.readTree(response.body() == null ? new byte[0] : response.body());
        } catch (IOException error) {
            fail(error.getMessage());
            return;
        }
        Map<String, Flag> next = new LinkedHashMap<>();
        for (JsonNode raw : root.withArray("flags")) {
            Flag flag = parseFlag(raw);
            next.put(flag.key(), flag);
        }
        List<Consumer<Map<String, Flag>>> current;
        Map<String, Flag> snapshot;
        lock.lock();
        try {
            if (seenGeneration != generation) {
                return;
            }
            for (Flag flag : defaultFlagMap().values()) {
                next.putIfAbsent(flag.key(), flag);
            }
            flags.clear();
            flags.putAll(next);
            if (root.hasNonNull("configurationVersion")) {
                version = root.get("configurationVersion").asLong();
            }
            String nextEtag = header(response.headers(), "etag");
            if (nextEtag != null) {
                etag = nextEtag;
            }
            lastError = null;
            snapshot = new LinkedHashMap<>(flags);
            current = List.copyOf(listeners);
        } finally {
            lock.unlock();
        }
        for (Consumer<Map<String, Flag>> listener : current) {
            try {
                listener.accept(snapshot);
            } catch (RuntimeException ignored) {
                // un listener ne doit pas casser l'évaluation
            }
        }
    }

    public FlushResult flush(Duration timeout) {
        if (!flushLock.tryLock()) {
            lock.lock();
            try {
                return new FlushResult(0, queue.size(), true);
            } finally {
                lock.unlock();
            }
        }
        try {
            if (!connectivity.isOnline()) {
                lock.lock();
                try {
                    return new FlushResult(0, queue.size(), false);
                } finally {
                    lock.unlock();
                }
            }
            int flushed = 0;
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                if (System.nanoTime() > deadline) {
                    return remaining(flushed, true);
                }
                List<Map<String, Object>> batch;
                byte[] payload;
                lock.lock();
                try {
                    if (suspended || queue.isEmpty()) {
                        return new FlushResult(flushed, queue.size(), false);
                    }
                    batch = takeBatch();
                    payload = JSON.writeValueAsBytes(Map.of("events", batch));
                } catch (IOException error) {
                    fail(error.getMessage());
                    return remaining(flushed, false);
                } finally {
                    lock.unlock();
                }
                HttpResult response;
                try {
                    response = transport.exchange(
                            "POST",
                            ingestHost + "/api/v1/ingest/events",
                            Map.of(SDK_HEADER, sdkKey, "Content-Type", "application/json"),
                            payload);
                } catch (IOException error) {
                    requeue(batch);
                    fail(error.getMessage());
                    return remaining(flushed, false);
                }
                if (response.status() == 401 || response.status() == 403) {
                    requeue(batch);
                    lock.lock();
                    try {
                        suspended = true;
                        lastError = "Ingest HTTP " + response.status();
                        return new FlushResult(flushed, queue.size(), false);
                    } finally {
                        lock.unlock();
                    }
                }
                if (response.status() == 202 || (response.status() >= 200 && response.status() < 300)) {
                    JsonNode body = readQuiet(response.body());
                    List<Map<String, Object>> kept = reconcile(batch, body);
                    lock.lock();
                    try {
                        accepted += body.withArray("acceptedIds").size();
                        duplicates += body.withArray("duplicateIds").size();
                        rejected += body.withArray("rejected").size();
                        lastError = null;
                        queue.addAll(0, kept);
                        flushed += batch.size() - kept.size();
                        if (!kept.isEmpty()) {
                            return new FlushResult(flushed, queue.size(), false);
                        }
                    } finally {
                        lock.unlock();
                    }
                    continue;
                }
                requeue(batch);
                fail("Ingest HTTP " + response.status());
                return remaining(flushed, false);
            }
        } finally {
            flushLock.unlock();
            persist();
        }
    }

    private void persist() {
        StoredSession session;
        lock.lock();
        try {
            session = new StoredSession(
                    anonymousId,
                    userId,
                    new LinkedHashMap<>(traits),
                    new ArrayList<>(queue));
        } finally {
            lock.unlock();
        }
        sessionStore.save(session);
    }

    public Runnable subscribe(Consumer<Map<String, Flag>> listener) {
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    public void resume() {
        lock.lock();
        try {
            suspended = false;
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Object> getIdentity() {
        lock.lock();
        try {
            Map<String, Object> identity = new LinkedHashMap<>();
            identity.put("anonymousId", anonymousId);
            identity.put("userId", userId);
            identity.put("traits", new LinkedHashMap<>(traits));
            return identity;
        } finally {
            lock.unlock();
        }
    }

    public Diagnostics diagnostics() {
        lock.lock();
        try {
            return new Diagnostics(started, shuttingDown, queue.size(), accepted, duplicates, rejected, suspended, lastError, version);
        } finally {
            lock.unlock();
        }
    }

    private TrackReceipt capture(String kind, String name, Map<String, Object> properties, String eventId) {
        if (eventId == null) {
            eventId = "evt_" + UUID.randomUUID().toString().replace("-", "");
        }
        if (name == null || name.isBlank()) {
            return new TrackReceipt(eventId, false, "INVALID_EVENT");
        }
        try {
            JSON.writeValueAsBytes(properties);
        } catch (IOException error) {
            return new TrackReceipt(eventId, false, "INVALID_EVENT");
        }
        boolean shouldFlush;
        lock.lock();
        try {
            if (shuttingDown) {
                return new TrackReceipt(eventId, false, "SHUTTING_DOWN");
            }
            if (!started) {
                return new TrackReceipt(eventId, false, "NOT_STARTED");
            }
            if (queue.size() >= MAX_QUEUE) {
                return new TrackReceipt(eventId, false, "QUEUE_FULL");
            }
            sequence++;
            Map<String, Object> event = new LinkedHashMap<>();
            event.put("schemaVersion", 1);
            event.put("eventId", eventId);
            event.put("kind", kind);
            event.put("name", name);
            event.put("occurredAt", ISO.format(Instant.now()));
            event.put("anonymousId", anonymousId);
            if (userId != null) {
                event.put("userId", userId);
            }
            event.put("properties", properties);
            event.put("context", Map.of("library", Map.of("name", SDK_NAME, "version", SDK_VERSION)));
            event.put("sdk", Map.of("name", SDK_NAME, "version", SDK_VERSION));
            event.put("sourceInstanceId", sourceId);
            event.put("sequence", sequence);
            queue.add(event);
            shouldFlush = queue.size() >= maxEvents;
        } finally {
            lock.unlock();
        }
        persist();
        if (shouldFlush) {
            flush(Duration.ofSeconds(5));
        }
        return new TrackReceipt(eventId, true, null);
    }

    private TrackReceipt emitExposure(String key, Map<String, Object> details, boolean requireExperiment) {
        String dedupe;
        Map<String, Object> properties;
        String eventId = UUID.randomUUID().toString();
        lock.lock();
        try {
            Flag flag = flags.get(key);
            Experiment experiment = flag == null ? null : flag.experiment();
            if (requireExperiment && (experiment == null || !experiment.inExperiment() || experiment.id() == null || experiment.id().isBlank())) {
                return new TrackReceipt("", false, "NOT_IN_EXPERIMENT");
            }
            String identity = userId != null ? userId : anonymousId;
            String experimentId = experiment == null ? null : experiment.id();
            dedupe = experimentId != null && !experimentId.isBlank() ? identity + ":exp:" + experimentId : identity + ":" + key;
            if (exposureSeen.contains(dedupe)) {
                return new TrackReceipt("", false, "DUPLICATE_EXPOSURE");
            }
            exposureSeen.add(dedupe);
            String variant = experiment != null ? experiment.variant() : null;
            if (variant == null || variant.isBlank()) {
                variant = flag == null ? null : flag.variant();
            }
            if (variant == null || variant.isBlank()) {
                variant = flag != null && flag.enabled() ? "on" : "off";
            }
            properties = new LinkedHashMap<>();
            properties.put("featureKey", key);
            properties.put("variant", variant);
            properties.put("configurationVersion", version != 0 ? version : (flag == null ? 0 : flag.configurationVersion()));
            properties.putAll(details);
            if (experimentId != null && !experimentId.isBlank()) {
                String subjectType = experiment.subjectType() == null || experiment.subjectType().isBlank()
                        ? "USER" : experiment.subjectType();
                properties.put("experimentId", experimentId);
                properties.put("subjectType", subjectType);
                properties.put("subjectKey", subjectKey(subjectType, traits, userId, anonymousId));
            }
        } finally {
            lock.unlock();
        }
        TrackReceipt receipt = capture("exposure", "$exposure", properties, eventId);
        if (!receipt.queued()) {
            lock.lock();
            try {
                exposureSeen.remove(dedupe);
            } finally {
                lock.unlock();
            }
        }
        return receipt;
    }

    private Map<String, Object> evaluationContext() {
        Map<String, Object> context = new LinkedHashMap<>();
        context.put("anonymousId", anonymousId);
        if (userId != null) {
            context.put("userId", userId);
        }
        context.putAll(traits);
        return context;
    }

    private Map<String, Flag> defaultFlagMap() {
        Map<String, Flag> map = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : defaults.entrySet()) {
            if (entry.getValue() instanceof Boolean enabled) {
                map.put(entry.getKey(), new Flag(entry.getKey(), enabled, null, null, null, 0, null));
            } else {
                map.put(entry.getKey(), new Flag(entry.getKey(), true, entry.getValue(), null, null, 0, null));
            }
        }
        return map;
    }

    private void applyDefaults() {
        flags.clear();
        flags.putAll(defaultFlagMap());
        etag = null;
    }

    private List<Map<String, Object>> takeBatch() throws IOException {
        List<Map<String, Object>> batch = new ArrayList<>();
        for (Map<String, Object> event : queue) {
            List<Map<String, Object>> candidate = new ArrayList<>(batch);
            candidate.add(event);
            if (!batch.isEmpty() && JSON.writeValueAsBytes(Map.of("events", candidate)).length > MAX_BATCH_BYTES) {
                break;
            }
            batch.add(event);
            if (batch.size() >= maxEvents) {
                break;
            }
        }
        queue.subList(0, batch.size()).clear();
        return batch;
    }

    private void requeue(List<Map<String, Object>> batch) {
        lock.lock();
        try {
            queue.addAll(0, batch);
        } finally {
            lock.unlock();
        }
    }

    private void fail(String message) {
        lock.lock();
        try {
            lastError = message;
        } finally {
            lock.unlock();
        }
    }

    private FlushResult remaining(int flushed, boolean timedOut) {
        lock.lock();
        try {
            return new FlushResult(flushed, queue.size(), timedOut);
        } finally {
            lock.unlock();
        }
    }

    private void armTimers() {
        if (flushIntervalMs <= 0 && pollIntervalMs <= 0) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "flagfix-sdk");
            thread.setDaemon(true);
            return thread;
        });
        if (flushIntervalMs > 0) {
            tasks.add(executor.scheduleWithFixedDelay(
                    () -> flush(Duration.ofSeconds(5)), flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS));
        }
        if (pollIntervalMs > 0) {
            tasks.add(executor.scheduleWithFixedDelay(this::refreshFlags, pollIntervalMs, pollIntervalMs, TimeUnit.MILLISECONDS));
        }
    }

    private static Flag parseFlag(JsonNode raw) {
        JsonNode experimentNode = raw.get("experiment");
        Experiment experiment = null;
        if (experimentNode != null && experimentNode.isObject()) {
            experiment = new Experiment(
                    text(experimentNode, "id"),
                    text(experimentNode, "variant"),
                    experimentNode.path("inExperiment").asBoolean(false),
                    text(experimentNode, "subjectType"));
        }
        return new Flag(
                raw.path("key").asText(""),
                raw.path("enabled").asBoolean(false),
                convert(raw.get("value")),
                text(raw, "reason"),
                text(raw, "variant"),
                raw.path("configurationVersion").asLong(0),
                experiment);
    }

    private static Object convert(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        if (node.isIntegralNumber()) {
            return node.longValue();
        }
        if (node.isNumber()) {
            return node.doubleValue();
        }
        if (node.isTextual()) {
            return node.asText();
        }
        if (node.isObject()) {
            Map<String, Object> map = new LinkedHashMap<>();
            node.fields().forEachRemaining(entry -> map.put(entry.getKey(), convert(entry.getValue())));
            return map;
        }
        if (node.isArray()) {
            List<Object> list = new ArrayList<>();
            node.forEach(item -> list.add(convert(item)));
            return list;
        }
        return node.asText();
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        String text = value.asText();
        return text.isBlank() ? null : text;
    }

    private static String subjectKey(String subjectType, Map<String, Object> traits, String userId, String anonymousId) {
        String kind = subjectType == null ? "USER" : subjectType.toUpperCase(java.util.Locale.ROOT);
        String picked = switch (kind) {
            case "ACCOUNT" -> pick(traits, "accountId", "account_id");
            case "ORGANIZATION" -> pick(traits, "organizationId", "organization_id", "orgId");
            case "DEVICE" -> {
                String device = pick(traits, "deviceId", "device_id");
                yield device != null ? device : anonymousId.replaceFirst("^\\$device:", "");
            }
            default -> pick(traits, "userId", "user_id", "anonymousId", "anonymous_id");
        };
        if (picked != null) {
            return picked;
        }
        return userId != null ? userId : anonymousId;
    }

    private static String pick(Map<String, Object> traits, String... keys) {
        for (String key : keys) {
            Object value = traits.get(key);
            if (value instanceof String text && !text.isBlank() && !"null".equals(text)) {
                return text.trim();
            }
        }
        return null;
    }

    private static List<Map<String, Object>> reconcile(List<Map<String, Object>> batch, JsonNode body) {
        java.util.Set<String> confirmed = new java.util.HashSet<>();
        body.withArray("acceptedIds").forEach(node -> confirmed.add(node.asText()));
        body.withArray("duplicateIds").forEach(node -> confirmed.add(node.asText()));
        for (JsonNode item : body.withArray("rejected")) {
            if (!item.path("retryable").asBoolean(false)) {
                confirmed.add(item.path("eventId").asText());
            }
        }
        List<Map<String, Object>> kept = new ArrayList<>();
        for (Map<String, Object> event : batch) {
            if (!confirmed.contains(String.valueOf(event.get("eventId")))) {
                kept.add(event);
            }
        }
        return kept;
    }

    private static JsonNode readQuiet(byte[] body) {
        try {
            if (body == null || body.length == 0) {
                return JSON.createObjectNode();
            }
            return JSON.readTree(body);
        } catch (IOException error) {
            return JSON.createObjectNode();
        }
    }

    static String resolveIngestHost(String apiHost, String ingestHost) {
        if (ingestHost != null && !ingestHost.isBlank()) {
            return strip(ingestHost);
        }
        URI uri = URI.create(strip(apiHost));
        if (uri.getPort() == 18080) {
            String host = uri.getHost();
            if (host.contains(":")) {
                host = "[" + host + "]";
            }
            return uri.getScheme() + "://" + host + ":18081";
        }
        return strip(apiHost);
    }

    private static String strip(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }

    private static String header(Map<String, String> headers, String name) {
        if (headers == null) {
            return null;
        }
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        return null;
    }

    public record Flag(
            String key,
            boolean enabled,
            Object value,
            String reason,
            String variant,
            long configurationVersion,
            Experiment experiment) {}

    public record Experiment(String id, String variant, boolean inExperiment, String subjectType) {}

    public record TrackReceipt(String eventId, boolean queued, String reason) {}

    public record FlushResult(int flushed, int remaining, boolean timedOut) {}

    public record ExperimentView(
            Flag flag,
            Object value,
            boolean enabled,
            String variant,
            Experiment experiment,
            TrackReceipt exposure) {}

    public record Diagnostics(
            boolean started,
            boolean shuttingDown,
            int queueSize,
            int accepted,
            int duplicates,
            int rejected,
            boolean exportSuspended,
            String lastError,
            long configurationVersion) {}

    public static final class Builder {
        private String sdkKey;
        private String apiHost;
        private String mode = "server";
        private String ingestHost;
        private Integer flushIntervalMs;
        private Integer pollIntervalMs;
        private int maxEvents = 20;
        private Map<String, Object> defaultFlags = Map.of();
        private HttpTransport transport;
        private SessionStore sessionStore;
        private Connectivity connectivity;
        private Duration timeout = Duration.ofSeconds(10);

        public Builder sdkKey(String sdkKey) {
            this.sdkKey = sdkKey;
            return this;
        }

        public Builder apiHost(String apiHost) {
            this.apiHost = apiHost;
            return this;
        }

        public Builder mode(String mode) {
            this.mode = mode;
            return this;
        }

        public Builder ingestHost(String ingestHost) {
            this.ingestHost = ingestHost;
            return this;
        }

        public Builder flushIntervalMs(int flushIntervalMs) {
            this.flushIntervalMs = flushIntervalMs;
            return this;
        }

        public Builder pollIntervalMs(int pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
            return this;
        }

        public Builder maxEvents(int maxEvents) {
            this.maxEvents = maxEvents;
            return this;
        }

        public Builder defaultFlags(Map<String, Object> defaultFlags) {
            this.defaultFlags = defaultFlags == null ? Map.of() : defaultFlags;
            return this;
        }

        public Builder transport(HttpTransport transport) {
            this.transport = transport;
            return this;
        }

        public Builder sessionStore(SessionStore sessionStore) {
            this.sessionStore = sessionStore;
            return this;
        }

        public Builder connectivity(Connectivity connectivity) {
            this.connectivity = connectivity;
            return this;
        }

        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public FlagFixClient build() {
            return new FlagFixClient(this);
        }
    }
}
