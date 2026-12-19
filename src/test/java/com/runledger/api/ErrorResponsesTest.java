package com.runledger.api;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

class ErrorResponsesTest {

    @Test
    void terminalErrorsCarryNoRetryAndStableBody() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();

        ErrorResponses.write(response, ApiError.terminalConflict("run_not_active", "Run is not active"));

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getHeader("x-should-retry")).isEqualTo("false");
        assertThat(response.getHeader("Retry-After")).isNull();
        assertThat(response.getContentType()).startsWith("application/json");
        assertThat(response.getContentAsString()).contains(
                "\"code\":\"run_not_active\"",
                "\"message\":\"Run is not active\"",
                "\"type\":\"runledger_error\"");
    }

    @Test
    void stepInProgressCarriesRetryableHeaderAndRetryAfter() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();

        ErrorResponses.write(response, ApiError.stepInProgress(1));

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getHeader("x-should-retry")).isEqualTo("true");
        assertThat(response.getHeader("Retry-After")).isEqualTo("1");
        assertThat(response.getContentAsString()).contains("\"code\":\"step_in_progress\"");
    }

    @Test
    void preCommitUpstreamErrorIsNotRetryable() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();

        ErrorResponses.write(response, ApiError.upstreamIncomplete("no semantic event"));

        assertThat(response.getStatus()).isEqualTo(502);
        assertThat(response.getHeader("x-should-retry")).isEqualTo("false");
        assertThat(response.getContentAsString()).contains("\"code\":\"upstream_incomplete\"");
    }
}
