/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Topic name and glob pattern matching utilities for mappings and ownership rules.
 */
public final class TopicMatcher {

    static final int MAX_PATTERN_LENGTH = 249;
    private static final Pattern VALID_TOPIC_PATTERN = Pattern.compile("[a-zA-Z0-9._*?-]{1," + MAX_PATTERN_LENGTH + "}");
    private static final int MAX_MEMO_STATES = 10_000;

    private TopicMatcher() {
    }

    /**
     * Returns {@code true} if {@code value} is a syntactically valid topic name or glob pattern.
     */
    static boolean isValidTopicPattern(String value) {
        return value != null
                && !value.equals(".")
                && !value.equals("..")
                && VALID_TOPIC_PATTERN.matcher(value).matches();
    }

    /**
     * Returns {@code true} if {@code topic} matches the exact topic name or glob {@code pattern}.
     *
     * <p>{@code '*'} matches zero or more characters; {@code '?'} matches any single character;
     * all other characters (including {@code '.'}) match literally.
     */
    public static boolean matches(String pattern, String topic) {
        Objects.requireNonNull(pattern, "pattern");
        Objects.requireNonNull(topic, "topic");

        int p = 0;
        int t = 0;
        int starIdx = -1;
        int matchIdx = 0;

        while (t < topic.length()) {
            if (p < pattern.length() && (pattern.charAt(p) == '?' || pattern.charAt(p) == topic.charAt(t))) {
                p++;
                t++;
            } else if (p < pattern.length() && pattern.charAt(p) == '*') {
                starIdx = p;
                matchIdx = t;
                p++;
            } else if (starIdx != -1) {
                p = starIdx + 1;
                matchIdx++;
                t = matchIdx;
            } else {
                return false;
            }
        }

        while (p < pattern.length() && pattern.charAt(p) == '*') {
            p++;
        }

        return p == pattern.length();
    }

    /**
     * Returns {@code true} if an ownership rule's {@code ownerPattern} authorizes a mapping's
     * {@code mappingPattern} (that is, every topic matched by {@code mappingPattern} is also
     * matched by {@code ownerPattern}).
     */
    public static boolean covers(String ownerPattern, String mappingPattern) {
        Objects.requireNonNull(ownerPattern, "ownerPattern");
        Objects.requireNonNull(mappingPattern, "mappingPattern");

        String owner = coalesceStars(ownerPattern);
        String mapping = coalesceStars(mappingPattern);

        BitSet initial = new BitSet(owner.length() + 1);
        initial.set(0);
        epsilonClosure(owner, initial);

        Map<MemoKey, Boolean> memo = new HashMap<>();
        return checkCovers(owner, mapping, initial, 0, memo);
    }

    private static boolean checkCovers(
            String owner,
            String mapping,
            BitSet states,
            int mIdx,
            Map<MemoKey, Boolean> memo
    ) {
        if (states.isEmpty()) {
            return false;
        }
        if (mIdx == mapping.length()) {
            return states.get(owner.length());
        }

        MemoKey key = new MemoKey((BitSet) states.clone(), mIdx);
        Boolean cached = memo.get(key);
        if (cached != null) {
            return cached;
        }
        if (memo.size() >= MAX_MEMO_STATES) {
            return false;
        }

        boolean result;
        char mc = mapping.charAt(mIdx);
        if (mc == '*') {
            result = true;
            BitSet current = states;
            while (true) {
                if (!checkCovers(owner, mapping, current, mIdx + 1, memo)) {
                    result = false;
                    break;
                }
                BitSet next = stepWildcard(owner, current);
                if (next.equals(current)) {
                    break;
                }
                current = next;
            }
        } else if (mc == '?') {
            result = checkCovers(owner, mapping, stepWildcard(owner, states), mIdx + 1, memo);
        } else {
            result = checkCovers(owner, mapping, stepLiteral(owner, states, mc), mIdx + 1, memo);
        }

        memo.put(key, result);
        return result;
    }

    private static BitSet stepLiteral(String owner, BitSet states, char c) {
        BitSet next = new BitSet(owner.length() + 1);
        for (int i = states.nextSetBit(0); i >= 0 && i < owner.length(); i = states.nextSetBit(i + 1)) {
            char oc = owner.charAt(i);
            if (oc == '*') {
                next.set(i);
            } else if (oc == '?' || oc == c) {
                next.set(i + 1);
            }
        }
        epsilonClosure(owner, next);
        return next;
    }

    private static BitSet stepWildcard(String owner, BitSet states) {
        BitSet next = new BitSet(owner.length() + 1);
        for (int i = states.nextSetBit(0); i >= 0 && i < owner.length(); i = states.nextSetBit(i + 1)) {
            char oc = owner.charAt(i);
            if (oc == '*') {
                next.set(i);
            } else if (oc == '?') {
                next.set(i + 1);
            }
        }
        epsilonClosure(owner, next);
        return next;
    }

    private static void epsilonClosure(String owner, BitSet states) {
        for (int i = 0; i < owner.length(); i++) {
            if (states.get(i) && owner.charAt(i) == '*') {
                states.set(i + 1);
            }
        }
    }

    private static String coalesceStars(String pattern) {
        StringBuilder sb = new StringBuilder(pattern.length());
        boolean prevStar = false;
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '*') {
                if (!prevStar) {
                    sb.append(c);
                }
                prevStar = true;
            } else {
                sb.append(c);
                prevStar = false;
            }
        }
        return sb.toString();
    }

    private record MemoKey(BitSet states, int mIdx) {
    }
}
