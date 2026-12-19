package com.runledger.ledger;

import com.runledger.api.ApiError;

/** Domain/ledger failure carrying the exact client-facing {@link ApiError} and retry headers. */
public class LedgerException extends RuntimeException {

    private final ApiError apiError;

    public LedgerException(ApiError apiError) {
        super(apiError.code() + ": " + apiError.message());
        this.apiError = apiError;
    }

    public ApiError apiError() {
        return apiError;
    }
}
