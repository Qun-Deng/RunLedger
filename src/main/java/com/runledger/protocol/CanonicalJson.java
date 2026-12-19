package com.runledger.protocol;

import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * JSON parsing/serialization plus the canonicalization and hashing helpers shared by the
 * protocol kernel (M1) and later ledger/idempotency/Loop Guard code.
 *
 * <p>Canonical form for hashing: object keys sorted, array order preserved, no extra whitespace.
 * We intentionally do not sort tool arrays or messages.</p>
 */
public final class CanonicalJson {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final HexFormat HEX = HexFormat.of();

    private CanonicalJson() {
    }

    public static JsonMapper mapper() {
        return MAPPER;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> parseObject(String json) {
        if (json == null || json.isBlank()) {
            throw new ProtocolValidationException("invalid_json", "JSON body is empty");
        }
        try {
            Object value = MAPPER.readValue(json, Object.class);
            if (!(value instanceof Map<?, ?>)) {
                throw new ProtocolValidationException("invalid_json", "JSON root must be an object");
            }
            return (Map<String, Object>) value;
        } catch (ProtocolValidationException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new ProtocolValidationException("invalid_json", "Invalid JSON: " + safeMessage(e));
        }
    }

    public static String write(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (RuntimeException e) {
            throw new IllegalStateException("JSON serialization failed", e);
        }
    }

    public static String canonicalJson(Object value) {
        return write(canonicalValue(value));
    }

    /**
     * Returns a deterministic JSON-ready object: maps become key-sorted linked maps,
     * lists keep order, primitives are unchanged.
     */
    public static Object canonicalValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> sorted = new TreeMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                sorted.put(String.valueOf(entry.getKey()), canonicalValue(entry.getValue()));
            }
            return new LinkedHashMap<>(sorted);
        }
        if (value instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());
            for (Object item : list) {
                copy.add(canonicalValue(item));
            }
            return copy;
        }
        return value;
    }

    public static String sha256Hex(byte[] data) {
        try {
            return HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static String sha256Hex(String text) {
        return sha256Hex(text.getBytes(StandardCharsets.UTF_8));
    }

    public static byte[] hmacSha256(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static String hmacSha256Hex(byte[] key, byte[] data) {
        return HEX.formatHex(hmacSha256(key, data));
    }

    // ---- Small, tolerant getters used by protocol parsers -------------------------------

    public static String string(Object value) {
        return value instanceof String s ? s : null;
    }

    public static boolean bool(Object value) {
        return value instanceof Boolean b && b;
    }

    public static Long longValue(Object value) {
        if (value instanceof Number n) {
            return n.longValue();
        }
        return null;
    }

    public static Integer intValue(Object value) {
        if (value instanceof Number n) {
            return n.intValue();
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> map(Object value) {
        return value instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    @SuppressWarnings("unchecked")
    public static List<Object> list(Object value) {
        return value instanceof List<?> l ? (List<Object>) l : null;
    }

    private static String safeMessage(Exception e) {
        String m = e.getMessage();
        return m == null ? e.getClass().getSimpleName() : m;
    }
}
