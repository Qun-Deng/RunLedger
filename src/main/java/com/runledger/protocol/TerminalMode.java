package com.runledger.protocol;

/**
 * How an upstream profile defines a normal successful end of an OpenAI Chat SSE stream.
 * The gateway must not treat a missing {@code [DONE]} as success unless the route explicitly
 * declares FINISH_REASON_SUFFICIENT.
 */
public enum TerminalMode {
    /** Require the OpenAI sentinel frame {@code data: [DONE]}. */
    REQUIRE_DONE("require_done"),
    /** A valid finish_reason + terminal usage chunk + clean EOF is sufficient. */
    FINISH_REASON_SUFFICIENT("finish_reason_sufficient");

    private final String wireName;

    TerminalMode(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }

    public static TerminalMode fromWireName(String value) {
        if (value == null) {
            return REQUIRE_DONE;
        }
        for (TerminalMode mode : values()) {
            if (mode.wireName.equals(value)) {
                return mode;
            }
        }
        throw new ProtocolValidationException("invalid_terminal_mode", "Unknown terminal_mode: " + value);
    }
}
