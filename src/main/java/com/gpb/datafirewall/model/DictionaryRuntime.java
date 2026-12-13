package com.gpb.datafirewall.model;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * In-JVM holder of rule dictionaries ({@code datafirewall.rule_dictionaries} /
 * {@code datafirewall.rule_dictionary_items}).
 *
 * <p>Only active rows are loaded (active dictionary + active items), so every
 * lookup here implicitly enforces {@code is_active = true} for both tables.</p>
 *
 * <p>Compiled rule bytecode calls {@link #exists} / {@link #value} directly.
 * Both methods read only the published immutable snapshot, never the database.
 * The snapshot is replaced atomically on cache reload via {@link #install}.</p>
 *
 * <p>Structure: {@code dictionaryCode -> list(item_value fields)}.</p>
 *
 * <p>Condition encoding (built at compile time by the rule generator):
 * for condition {@code i} the item field is {@code fields[i]}, the operator is
 * {@code ops[i]} and the right operand is either a constant {@code literals[i]}
 * or, when {@code fieldRefs[i] != null}, the message field {@code fieldRefs[i]}
 * resolved from {@code data} at check time.</p>
 */
public final class DictionaryRuntime {

    public static final int OP_EQ = 0;
    public static final int OP_NE = 1;
    public static final int OP_REGEX = 2;
    public static final int OP_NOT_REGEX = 3;
    public static final int OP_IS_NULL = 4;
    public static final int OP_IS_NOT_NULL = 5;

    private static final int PATTERN_CACHE_MAX = 10_000;

    private static volatile Map<String, List<Map<String, String>>> dictionaries = Map.of();
    private static final ConcurrentHashMap<String, Pattern> PATTERN_CACHE = new ConcurrentHashMap<>();

    private DictionaryRuntime() {
    }

    public static void install(Map<String, List<Map<String, String>>> data) {
        dictionaries = data == null ? Map.of() : data;
        PATTERN_CACHE.clear();
    }

    public static Map<String, List<Map<String, String>>> current() {
        return dictionaries;
    }

    public static int dictionaryCount() {
        return dictionaries.size();
    }

    public static int itemCount() {
        int total = 0;
        for (List<Map<String, String>> items : dictionaries.values()) {
            total += items.size();
        }
        return total;
    }

    public static boolean exists(Map<String, String> data, String code, String[] fields,
            int[] ops, String[] literals, String[] fieldRefs) {
        List<Map<String, String>> items = dictionaries.get(code);
        if (items == null || items.isEmpty()) {
            return false;
        }
        for (Map<String, String> item : items) {
            if (matches(item, data, fields, ops, literals, fieldRefs)) {
                return true;
            }
        }
        return false;
    }

    public static String value(Map<String, String> data, String code, String outField,
            String[] fields, int[] ops, String[] literals, String[] fieldRefs) {
        List<Map<String, String>> items = dictionaries.get(code);
        if (items == null || items.isEmpty()) {
            return null;
        }
        for (Map<String, String> item : items) {
            if (matches(item, data, fields, ops, literals, fieldRefs)) {
                return item.get(outField);
            }
        }
        return null;
    }

    private static boolean matches(Map<String, String> item, Map<String, String> data,
            String[] fields, int[] ops, String[] literals, String[] fieldRefs) {
        for (int i = 0; i < fields.length; i++) {
            String itemValue = item.get(fields[i]);
            String right = fieldRefs[i] != null
                    ? (data == null ? null : data.get(fieldRefs[i]))
                    : literals[i];

            switch (ops[i]) {
                case OP_EQ:
                    if (!java.util.Objects.equals(itemValue, right)) {
                        return false;
                    }
                    break;
                case OP_NE:
                    if (java.util.Objects.equals(itemValue, right)) {
                        return false;
                    }
                    break;
                case OP_REGEX:
                    // The item value holds the regex, the right side is the subject under test.
                    if (itemValue == null || itemValue.isEmpty() || right == null) {
                        return false;
                    }
                    if (!compile(itemValue).matcher(right).find()) {
                        return false;
                    }
                    break;
                case OP_NOT_REGEX:
                    if (itemValue == null || itemValue.isEmpty() || right == null) {
                        return false;
                    }
                    if (compile(itemValue).matcher(right).find()) {
                        return false;
                    }
                    break;
                case OP_IS_NULL:
                    if (itemValue != null) {
                        return false;
                    }
                    break;
                case OP_IS_NOT_NULL:
                    if (itemValue == null) {
                        return false;
                    }
                    break;
                default:
                    return false;
            }
        }
        return true;
    }

    private static Pattern compile(String regex) {
        Pattern cached = PATTERN_CACHE.get(regex);
        if (cached != null) {
            return cached;
        }
        Pattern compiled = Pattern.compile(regex);
        if (PATTERN_CACHE.size() >= PATTERN_CACHE_MAX) {
            PATTERN_CACHE.clear();
        }
        PATTERN_CACHE.put(regex, compiled);
        return compiled;
    }
}