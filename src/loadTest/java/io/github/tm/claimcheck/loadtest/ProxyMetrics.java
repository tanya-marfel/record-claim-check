/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** One reading of the proxy's Prometheus endpoint, or the difference between two. */
final class ProxyMetrics {

    private static final Pattern SAMPLE = Pattern.compile("([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\\{(.*)})?\\s+(\\S+)(?:\\s+\\d+)?");
    private static final Pattern LABEL = Pattern.compile("([a-zA-Z_][a-zA-Z0-9_]*)=\"((?:[^\"\\\\]|\\\\.)*)\"");

    private final Map<Series, Double> samples;

    private ProxyMetrics(Map<Series, Double> samples) {
        this.samples = samples;
    }

    static ProxyMetrics parse(String exposition) {
        var samples = new LinkedHashMap<Series, Double>();
        exposition.lines()
                .filter(line -> !line.startsWith("#"))
                .map(SAMPLE::matcher)
                .filter(java.util.regex.Matcher::matches)
                .forEach(line -> samples.put(new Series(line.group(1), labelsOf(line.group(2))), numberOf(line.group(3))));
        return new ProxyMetrics(samples);
    }

    /** The reading of a proxy that is gone, which a report shows as unknown rather than as zero. */
    static ProxyMetrics unavailable() {
        return new ProxyMetrics(Map.of());
    }

    boolean isUnavailable() {
        return samples.isEmpty();
    }

    /** What the counters gained since {@code earlier}. Meaningless across a proxy restart. */
    ProxyMetrics since(ProxyMetrics earlier) {
        var gained = new LinkedHashMap<Series, Double>();
        samples.forEach((series, value) -> gained.put(series, value - earlier.samples.getOrDefault(series, 0d)));
        return new ProxyMetrics(gained);
    }

    double sum(String name, Map<String, String> labels) {
        return samples.entrySet().stream()
                .filter(sample -> sample.getKey().matches(name, labels))
                .mapToDouble(Map.Entry::getValue)
                .sum();
    }

    /**
     * The quantile of a histogram, interpolated within its bucket as Prometheus does, in the
     * histogram's unit. A quantile beyond the last finite bucket returns that bucket's bound.
     */
    double quantile(String histogram, Map<String, String> labels, double quantile) {
        var buckets = cumulativeBuckets(histogram, labels);
        if (buckets.isEmpty() || buckets.getLast().count() == 0) {
            return Double.NaN;
        }
        double rank = quantile * buckets.getLast().count();
        double lowerBound = 0;
        double below = 0;
        for (var bucket : buckets) {
            if (bucket.count() >= rank) {
                if (Double.isInfinite(bucket.bound())) {
                    return lowerBound;
                }
                return lowerBound + (bucket.bound() - lowerBound) * (rank - below) / (bucket.count() - below);
            }
            lowerBound = bucket.bound();
            below = bucket.count();
        }
        return lowerBound;
    }

    /** The bound of the smallest bucket that holds every observation, which is infinite beyond the last finite one. */
    double upperBound(String histogram, Map<String, String> labels) {
        var buckets = cumulativeBuckets(histogram, labels);
        return buckets.stream()
                .filter(bucket -> bucket.count() >= buckets.getLast().count())
                .mapToDouble(Bucket::bound)
                .findFirst()
                .orElse(Double.NaN);
    }

    private List<Bucket> cumulativeBuckets(String histogram, Map<String, String> labels) {
        var byBound = new LinkedHashMap<Double, Double>();
        samples.forEach((series, count) -> {
            if (series.matches(histogram + "_bucket", labels)) {
                byBound.merge(numberOf(series.labels().get("le")), count, Double::sum);
            }
        });
        return byBound.entrySet().stream()
                .map(bucket -> new Bucket(bucket.getKey(), bucket.getValue()))
                .sorted(Comparator.comparingDouble(Bucket::bound))
                .toList();
    }

    private static Map<String, String> labelsOf(String text) {
        var labels = new LinkedHashMap<String, String>();
        if (text != null) {
            var label = LABEL.matcher(text);
            while (label.find()) {
                labels.put(label.group(1), label.group(2));
            }
        }
        return labels;
    }

    private static double numberOf(String text) {
        return switch (text) {
            case "+Inf" -> Double.POSITIVE_INFINITY;
            case "-Inf" -> Double.NEGATIVE_INFINITY;
            default -> Double.parseDouble(text);
        };
    }

    private record Series(String name, Map<String, String> labels) {
        boolean matches(String wantedName, Map<String, String> wantedLabels) {
            return name.equals(wantedName) && labels.entrySet().containsAll(wantedLabels.entrySet());
        }
    }

    private record Bucket(double bound, double count) {
    }
}
