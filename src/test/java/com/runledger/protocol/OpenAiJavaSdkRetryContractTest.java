package com.runledger.protocol;

import com.openai.client.OpenAIClient;
import com.openai.client.okhttp.OpenAIOkHttpClient;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C10b: real OpenAI Java SDK retry behavior against a mock gateway. The negative control
 * (bare 409 is retried) proves the SDK/mock are actually exercising default retry logic.
 */
class OpenAiJavaSdkRetryContractTest {

    private MockWebServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = new MockWebServer();
        server.start();
    }

    @AfterEach
    void stopServer() throws IOException {
        server.shutdown();
    }

    @Test
    void terminal409WithShouldRetryFalseIsSentOnce() {
        enqueueConflicts(3, false, null);

        OpenAIClient client = client();
        assertThatThrownBy(client.models()::list).isInstanceOf(RuntimeException.class);

        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test
    void bare409IsRetriedByDefault_negativeControl() {
        enqueueConflicts(3, null, null);

        OpenAIClient client = client();
        assertThatThrownBy(client.models()::list).isInstanceOf(RuntimeException.class);

        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    @Test
    void shouldRetryTrueWithRetryAfterIsRetried() {
        enqueueConflicts(3, true, "0");

        OpenAIClient client = client();
        assertThatThrownBy(client.models()::list).isInstanceOf(RuntimeException.class);

        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    @Test
    void paymentRequired402IsNotRetried() {
        for (int i = 0; i < 3; i++) {
            server.enqueue(new MockResponse()
                    .setResponseCode(402)
                    .setHeader("Content-Type", "application/json")
                    .setBody("{\"error\":{\"message\":\"budget exceeded\",\"type\":\"runledger_error\",\"code\":\"run_budget_exceeded\"}}"));
        }

        OpenAIClient client = client();
        assertThatThrownBy(client.models()::list).isInstanceOf(RuntimeException.class);

        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    private OpenAIClient client() {
        return OpenAIOkHttpClient.builder()
                .apiKey("test-key")
                .baseUrl(server.url("/").toString())
                .maxRetries(2)
                .timeout(Duration.ofSeconds(10))
                .build();
    }

    private void enqueueConflicts(int count, Boolean shouldRetry, String retryAfter) {
        for (int i = 0; i < count; i++) {
            MockResponse response = new MockResponse()
                    .setResponseCode(409)
                    .setHeader("Content-Type", "application/json")
                    .setBody("{\"error\":{\"message\":\"conflict\",\"type\":\"runledger_error\",\"code\":\"run_not_active\"}}");
            if (shouldRetry != null) {
                response.setHeader("x-should-retry", shouldRetry.toString());
            }
            if (retryAfter != null) {
                response.setHeader("Retry-After", retryAfter);
            }
            server.enqueue(response);
        }
    }
}
