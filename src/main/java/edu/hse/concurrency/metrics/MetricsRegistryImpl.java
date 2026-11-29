package edu.hse.concurrency.metrics;

import java.util.Map;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

public class MetricsRegistryImpl implements MetricsRegistry {

    private record Subscription(RegistrationListener listener, AtomicBoolean closed) {}

    private final ConcurrentHashMap<MetricId, Object> metrics = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, long[]> timerBounds = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<Subscription> listeners = new CopyOnWriteArrayList<>();

    public MetricsRegistryImpl() {
    }

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total: " + name);
        }
        return (Counter) register(id, MetricType.COUNTER, CounterImpl::new);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        var id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds")
                || name.endsWith("_bucket") || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Invalid gauge name: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, GaugeImpl::new);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(tags, "tags");
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");

        var id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds: " + name);
        }

        long[] bounds = upperBoundsNanos.clone();
        validateBounds(bounds);

        long[] existingBounds = timerBounds.putIfAbsent(name, bounds);
        if (existingBounds != null && !Arrays.equals(existingBounds, bounds)) {
            throw new IllegalArgumentException("Timer bounds mismatch for: " + name);
        }
        return (Timer) register(id, MetricType.TIMER, () -> new TimerImpl(bounds));
    }

    private Object register(MetricId id, MetricType type, Supplier<Object> factory) {
        Object existing = metrics.get(id);
        if (existing != null) {
            return existing;
        }

        Object created = factory.get();
        Object winner = metrics.putIfAbsent(id, created);
        if (winner != null) {
            return winner;
        }

        for (var sub : listeners) {
            try {
                sub.listener().onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
        return created;
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Objects.requireNonNull(listener, "listener");
        var sub = new Subscription(listener, new AtomicBoolean(false));
        listeners.add(sub);
        return () -> {
            if (sub.closed().compareAndSet(false, true)) {
                listeners.remove(sub);
            }
        };
    }

    @Override
    public String scrape() {
        var byName = new LinkedHashMap<String, List<MetricId>>();
        for (MetricId id : metrics.keySet()) {
            byName.computeIfAbsent(id.name(), k -> new ArrayList<>()).add(id);
        }

        var out = new StringBuilder();
        for (var group : byName.entrySet()) {
            String name = group.getKey();
            List<MetricId> ids = group.getValue();
            Object first = metrics.get(ids.getFirst());

            if (first instanceof Counter) {
                out.append("# TYPE ").append(name).append(" counter\n");
                for (MetricId id : ids) {
                    var counter = (Counter) metrics.get(id);
                    appendLine(out, name, formatTags(id.tags()), String.valueOf(counter.count()));
                }
            } else if (first instanceof Gauge) {
                out.append("# TYPE ").append(name).append(" gauge\n");
                for (MetricId id : ids) {
                    var gauge = (Gauge) metrics.get(id);
                    appendLine(out, name, formatTags(id.tags()), String.valueOf(gauge.get()));
                }
            } else if (first instanceof TimerImpl) {
                out.append("# TYPE ").append(name).append(" histogram\n");
                for (MetricId id : ids) {
                    var timer = (TimerImpl) metrics.get(id);
                    appendHistogram(out, name, formatTags(id.tags()), timer);
                }
            }
        }
        return out.toString();
    }

    private static void validateBounds(long[] bounds) {
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("Bounds count must be between 1 and 20");
        }
        for (int i = 0; i < bounds.length; i++) {
            if (bounds[i] < 0 || (i > 0 && bounds[i] <= bounds[i - 1])) {
                throw new IllegalArgumentException("Bounds must be non-negative and strictly increasing");
            }
        }
    }

    private static void appendHistogram(StringBuilder out, String name, String tags, TimerImpl timer) {
        TimerSnapshot snap = timer.snapshot();
        long[] bounds = timer.upperBoundsNanos();
        List<Long> buckets = snap.cumulativeBuckets();

        for (int i = 0; i < bounds.length; i++) {
            appendBucket(out, name, tags, toSeconds(bounds[i]), buckets.get(i));
        }
        appendBucket(out, name, tags, "+Inf", buckets.get(bounds.length));
        appendLine(out, name + "_count", tags, String.valueOf(snap.count()));
        appendLine(out, name + "_sum", tags, toSeconds(snap.totalNanos()));
    }

    private static void appendLine(StringBuilder out, String name, String tags, String value) {
        out.append(name);
        if (!tags.isEmpty()) {
            out.append('{').append(tags).append('}');
        }
        out.append(' ').append(value).append('\n');
    }

    private static void appendBucket(StringBuilder out, String name, String tags, String le, long count) {
        out.append(name).append("_bucket{");
        if (!tags.isEmpty()) {
            out.append(tags).append(',');
        }
        out.append("le=\"").append(le).append("\"} ").append(count).append('\n');
    }

    private static String formatTags(Map<String, String> tags) {
        if (tags.isEmpty()) {
            return "";
        }
        var joiner = new StringJoiner(",");
        for (var e : tags.entrySet()) {
            String escaped = e.getValue()
                    .replace("\\", "\\\\")
                    .replace("\"", "\\\"")
                    .replace("\n", "\\n");
            joiner.add(e.getKey() + "=\"" + escaped + "\"");
        }
        return joiner.toString();
    }

    private static String toSeconds(long nanos) {
        return nanos == 0 ? "0" : BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }
}