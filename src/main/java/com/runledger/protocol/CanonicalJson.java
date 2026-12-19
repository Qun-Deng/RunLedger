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

    public static Boolean strictBool(Object value, String field) {
        if (value == null) {
            return null;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        throw new ProtocolValidationException("invalid_request", field + " must be a boolean");
    }

    public static Long longValue(Object value) {
        if (value instanceof Integer i) {
            return i.longValue();
        }
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof Short s) {
            return s.longValue();
        }
        if (value instanceof Byte b) {
            return b.longValue();
        }
        if (value instanceof java.math.BigInteger bi) {
            try {
                return bi.longValueExact();
            } catch (ArithmeticException e) {
                throw new ProtocolValidationException("invalid_request", "integer value out of 64-bit range");
            }
        }
        if (value instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isFinite(d) && d == Math.rint(d) && d >= Long.MIN_VALUE && d <= Long.MAX_VALUE) {
                return (long) d;
            }
            throw new ProtocolValidationException("invalid_request", "expected integer value, got " + value);
        }
        return null;
    }

    public static Integer intValue(Object value) {
        Long l = longValue(value);
        if (l == null) {
            return null;
        }
        if (l < Integer.MIN_VALUE || l > Integer.MAX_VALUE) {
            throw new ProtocolValidationException("invalid_request", "integer value out of 32-bit range");
        }
        return l.intValue();
    }

    public static Integer strictInt(Object value, String field) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Number)) {
            throw new ProtocolValidationException("invalid_request", field + " must be an integer");
        }
        try {
            return intValue(value);
        } catch (ProtocolValidationException e) {
            throw new ProtocolValidationException("invalid_request", field + " must be a 32-bit integer");
        }
    }

    public static Long strictLong(Object value, String field) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof Number)) {
            throw new ProtocolValidationException("invalid_request", field + " must be an integer");
        }
        try {
            return longValue(value);
        } catch (ProtocolValidationException e) {
            throw new ProtocolValidationException("invalid_request", field + " must be a 64-bit integer");
        }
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
