package com.runledger.api;

import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Intercepts Spring MVC message-reading exceptions caused by {@link MaxRequestSizeFilter}'s
 * bounded input stream (e.g., chunked requests exceeding 10 MiB without Content-Length) so they
 * return the contracted HTTP 413 {@link ApiError} JSON rather than Spring's default 400.
 */
@RestControllerAdvice
@Order(Ordered.HIGHEST_PRECEDENCE)
public class GlobalApiExceptionHandler {

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public void handleNotReadable(HttpMessageNotReadableException ex, HttpServletResponse response) {
        if (response.isCommitted()) {
            return;
        }
        response.reset();
        if (MaxRequestSizeFilter.isBodyTooLarge(ex)) {
            ErrorResponses.write(response, ApiError.payloadTooLarge(
                    "Request body exceeds " + MaxRequestSizeFilter.MAX_REQUEST_BYTES + " bytes"));
            return;
        }
        ErrorResponses.write(response, ApiError.invalidRequest("invalid_request", null,
                "Malformed or unreadable request body"));
    }
}
