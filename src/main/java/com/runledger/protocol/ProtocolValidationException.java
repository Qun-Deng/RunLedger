package com.runledger.protocol;

/** A protocol-level validation/parsing failure. The API layer maps this before any commit. */
public class ProtocolValidationException extends RuntimeException {

    private final String code;

    public ProtocolValidationException(String code, String message) {
        super(message);
        this.code = code;
    }

    public ProtocolValidationException(String code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
