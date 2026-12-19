package com.runledger.api;

import com.runledger.capture.CaptureService;
import com.runledger.capture.CaptureService.CaptureBuffer;
import com.runledger.capture.CaptureService.CapturedResponse;
import com.runledger.config.RunLedgerProperties;
import com.runledger.ledger.LedgerException;
import com.runledger.ledger.LedgerService;
import com.runledger.ledger.LedgerService.AdmissionCommand;
import com.runledger.ledger.LedgerService.AdmittedAttempt;
import com.runledger.ledger.LedgerService.DispatchResult;
import com.runledger.ledger.LedgerService.FailoverTransitionResult;
import com.runledger.ledger.LedgerService.IdempotencyLookup;
import com.runledger.ledger.LedgerService.SettlementResult;
import com.runledger.observability.RunLedgerMetrics;
import com.runledger.pricing.PricingEngine;
import com.runledger.protocol.CanonicalChatChunk;
import com.runledger.protocol.CanonicalChatRequest;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.CanonicalUsage;
import com.runledger.protocol.ChatStreamAssembler;
import com.runledger.protocol.ChatStreamAssembler.AssembledToolCall;
import com.runledger.protocol.OpenAiChatChunkParser;
import com.runledger.protocol.ProtocolValidationException;
import com.runledger.protocol.sse.SseEvent;
import com.runledger.protocol.sse.SseLimitException;
import com.runledger.protocol.sse.SseParser;
import com.runledger.routing.RouteHealthTracker;
import com.runledger.run.RunService;
import com.runledger.runtime.InFlightAttemptRegistry;
import com.runledger.runtime.InFlightAttemptRegistry.AttemptHandle;
import com.runledger.security.AuthService;
import com.runledger.security.AuthService.AuthenticatedKey;
import com.runledger.security.CryptoService;
import com.runledger.security.OutboundUrlValidator;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import okhttp3.Call;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okio.BufferedSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Governed OpenAI-compatible {@code /v1/chat/completions} data plane (M2 + M3).
 *
 * <p>Executes: Bearer Auth -> Run tenant/project/run-scoped authorization (BEFORE idempotency) ->
 * mandatory Idempotency-Key fast path (including encrypted Capture replay) -> single-TX Ledger
 * admission/retry claim -> multi-candidate pre-commit transparent failover with conditional pin
 * switching -> policy timeouts/deadlines/lease renewal & cross-replica Run cancellation ->
 * client-disconnect continue bounded by {@code detached_stream_limit} -> settlement + Loop Guard ->
 * isolated best-effort capture write -> {@code [DONE]}.</p>
 */
@RestController
@ConditionalOnProperty(
        prefix = "runledger.m1.protocol-harness",
        name = "enabled",
        havingValue = "false",
        matchIfMissing = true)
public class GovernedChatController {

    private static final Logger log = LoggerFactory.getLogger(GovernedChatController.class);
    private static final MediaType JSON = MediaType.parse("application/json");
    private static final int MAX_NON_STREAM_RESPONSE_BYTES = 16 * 1024 * 1024;
    private static final int MAX_PRELUDE_EVENTS = 64;
    private static final int MAX_PRELUDE_BYTES = 256 * 1024;
    private static final int READ_BUFFER_BYTES = 8192;

    private final AuthService authService;
    private final RunService runService;
    private final LedgerService ledgerService;
    private final CaptureService captureService;
    private final RouteHealthTracker routeHealth;
    private final InFlightAttemptRegistry inFlightRegistry;
    private final CryptoService crypto;
    private final RunLedgerProperties props;
    private final RunLedgerMetrics metrics;
    private final OkHttpClient upstreamClient;
    private final OpenAiChatChunkParser chunkParser = new OpenAiChatChunkParser();
    private final Semaphore detachedStreamPermits;
    private final AtomicLong detachedStreamContinuedCount = new AtomicLong();
    private final AtomicLong detachedStreamRejectedCount = new AtomicLong();
    private final ScheduledExecutorService timerScheduler = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "runledger-attempt-timer");
        t.setDaemon(true);
        return t;
    });
    private final ExecutorService leaseExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public GovernedChatController(
            AuthService authService,
            RunService runService,
            LedgerService ledgerService,
            CaptureService captureService,
            RouteHealthTracker routeHealth,
            InFlightAttemptRegistry inFlightRegistry,
            CryptoService crypto,
            OutboundUrlValidator urlValidator,
            RunLedgerProperties props,
            RunLedgerMetrics metrics) {
        this.authService = authService;
        this.runService = runService;
        this.ledgerService = ledgerService;
        this.captureService = captureService;
        this.routeHealth = routeHealth;
        this.inFlightRegistry = inFlightRegistry;
        this.crypto = crypto;
        this.props = props;
        this.metrics = metrics;
        this.detachedStreamPermits = new Semaphore(Math.max(0, props.getStreaming().getDetachedStreamLimit()));
        this.upstreamClient = new OkHttpClient.Builder()
                .dns(urlValidator.ssrfSafeDns())
                .followRedirects(false)
                .followSslRedirects(false)
                .connectTimeout(Duration.ofSeconds(3))
                .readTimeout(Duration.ofSeconds(30))
                .writeTimeout(Duration.ofSeconds(10))
                .build();
    }

    public long detachedStreamContinuedCount() {
        return detachedStreamContinuedCount.get();
    }

    public long detachedStreamRejectedCount() {
        return detachedStreamRejectedCount.get();
    }

    @PreDestroy
    public void shutdownScheduler() {
        timerScheduler.shutdownNow();
        leaseExecutor.shutdownNow();
    }

    @PostMapping("/v1/chat/completions")
    public void chatCompletions(@RequestBody(required = false) byte[] body,
                                HttpServletRequest request,
                                HttpServletResponse response) {
        long requestStartNanos = System.nanoTime();
        boolean isStreamRequest = false;
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            if (!caller.hasScope("chat:invoke")) {
                ErrorResponses.write(response, new ApiError(
                        403, "forbidden_scope", "API key lacks required scope 'chat:invoke'",
                        "auth_error", null, false, null));
                return;
            }

            UUID runId = parseRunId(request.getHeader("X-Run-Id"));
            MDC.put("run_id", runId.toString());
            runService.verifyRunAccess(caller, runId);

            String idempotencyKey = request.getHeader("Idempotency-Key");
            if (idempotencyKey == null || idempotencyKey.isBlank()) {
                ErrorResponses.write(response, ApiError.invalidRequest(
                        "idempotency_key_required", "Idempotency-Key",
                        "Governed /v1/chat/completions requires an Idempotency-Key header"));
                return;
            }
            if (idempotencyKey.length() > 255) {
                ErrorResponses.write(response, ApiError.invalidRequest(
                        "invalid_idempotency_key", "Idempotency-Key",
                        "Idempotency-Key exceeds 255 characters"));
                return;
            }

            String rawBody = body == null ? "" : new String(body, StandardCharsets.UTF_8);
            CanonicalChatRequest chat = CanonicalChatRequest.fromRaw(CanonicalJson.parseObject(rawBody));
            isStreamRequest = chat.stream();
            byte[] requestHmac = crypto.requestHmac(CanonicalJson.canonicalJson(chat.raw()));
            String toolsHash = chat.tools().isEmpty()
                    ? null
                    : CanonicalJson.sha256Hex(CanonicalJson.canonicalJson(chat.tools()));
            int inTokensBound = PricingEngine.estimateInputTokensUpperBound(chat);

            long admitStartNanos = System.nanoTime();
            AdmittedAttempt current;
            try {
                current = resolveOrAdmit(
                        runId, idempotencyKey, requestHmac, chat, inTokensBound, toolsHash, response);
                if (current != null) {
                    metrics.recordAdmission(true, "ok", System.nanoTime() - admitStartNanos);
                }
            } catch (LedgerException admitErr) {
                metrics.recordAdmission(false, admitErr.apiError().code(), System.nanoTime() - admitStartNanos);
                throw admitErr;
            }
            if (current == null) {
                return; // Replay or 409 already written.
            }

            // Multi-candidate pre-commit transparent failover loop (ADR-0003 & ADR-0006).
            Set<UUID> triedRoutes = new LinkedHashSet<>();
            while (current != null) {
                MDC.put("step_id", current.stepId().toString());
                MDC.put("attempt_id", current.attemptId().toString());
                MDC.put("route", current.route().name());
                triedRoutes.add(current.route().id());
                Request upstreamRequest = buildUpstreamRequest(chat, current);
                Call call = clientForAttempt(current).newCall(upstreamRequest);
                AtomicReference<String> cancelReason = new AtomicReference<>();

                // Register in-flight handle BEFORE markDispatchingChecked so concurrent LISTEN/NOTIFY
                // cancel is never missed in the pre-dispatch window (P2-2).
                AttemptHandle inFlight = inFlightRegistry.register(
                        current.runId(), current.attemptId(), call, cancelReason);
                AttemptOutcome outcome;
                try {
                    DispatchResult dispatch = ledgerService.markDispatchingChecked(
                            current.runId(), current.stepId(), current.attemptId());
                    if (dispatch != DispatchResult.DISPATCHING) {
                        ApiError err = switch (dispatch) {
                            case RUN_CANCELLED -> ApiError.terminalConflict(
                                    "run_cancelled", "Run was cancelled before upstream dispatch");
                            case RUN_EXPIRED -> ApiError.terminalConflict(
                                    "run_expired", "Run expired before upstream dispatch");
                            case NOT_DISPATCHABLE, DISPATCHING -> ApiError.terminalConflict(
                                    "attempt_not_dispatchable", "Attempt could not transition to dispatching");
                        };
                        writePreCommitError(response, err);
                        return;
                    }
                    if ("run_cancelled".equals(cancelReason.get())) {
                        // Cancel arrived after markDispatchingChecked but BEFORE call.execute() touched upstream!
                        ledgerService.settlePreCommitRelease(
                                current.runId(), current.stepId(), current.attemptId(),
                                false, "run_cancelled_before_send", null, true);
                        writePreCommitError(response, ApiError.terminalConflict(
                                "run_cancelled", "Run was cancelled before upstream dispatch"));
                        return;
                    }

                    outcome = chat.stream()
                            ? executeStreamingAttempt(chat, current, call, cancelReason, response)
                            : executeNonStreamingAttempt(current, call, cancelReason, response);
                } finally {
                    inFlightRegistry.unregister(inFlight);
                }

                if (outcome.finished()) {
                    return;
                }

                // Pre-commit failure eligible for potential failover.
                routeHealth.recordFailure(current.route().id());
                // Check policy & attempt budget BEFORE calling selectNextFallbackRoute so we never
                // waste a half-open probe when failover is disallowed or maxAttempts is exhausted.
                UUID nextRouteId = (current.policy().allowFallback()
                        && current.attemptNo() < current.policy().maxAttempts())
                        ? selectNextFallbackRoute(current, triedRoutes)
                        : null;

                if (nextRouteId == null) {
                    finalizePreCommitFailure(current, outcome, true);
                    writePreCommitError(response, outcome.error());
                    return;
                }

                // Single-TX atomic failover transition: finalizes old Attempt AND either admits
                // the next candidate or finalizes the Step (eliminates orphan in_progress window, P1-2).
                boolean definiteRetryable = outcome.failureKind() == FailureKind.DEFINITE_RETRYABLE;
                FailoverTransitionResult transition = ledgerService.transitionToFallbackAttempt(
                        current.runId(), current.stepId(), current.attemptId(),
                        definiteRetryable, outcome.errorClass(), outcome.upstreamStatus(), resolveAfter(),
                        nextRouteId, inTokensBound, chat.maxOutputTokens());
                switch (transition) {
                    case FailoverTransitionResult.Admitted admittedNext -> {
                        metrics.recordFailover(true);
                        current = admittedNext.attempt();
                    }
                    case FailoverTransitionResult.Denied denied -> {
                        metrics.recordFailover(false);
                        writePreCommitError(response, denied.error());
                        return;
                    }
                }
            }
        } catch (LedgerException e) {
            writePreCommitError(response, e.apiError());
        } catch (ProtocolValidationException e) {
            writePreCommitError(response, ApiError.invalidRequest(e.code(), null, e.getMessage()));
        } finally {
            metrics.recordRequestDuration(isStreamRequest, System.nanoTime() - requestStartNanos);
            MDC.remove("run_id");
            MDC.remove("step_id");
            MDC.remove("attempt_id");
            MDC.remove("route");
        }
    }

    private UUID selectNextFallbackRoute(AdmittedAttempt current, Set<UUID> triedRoutes) {
        if (!current.policy().allowFallback()) {
            return null;
        }
        for (UUID candidate : current.policy().candidateRouteIds()) {
            if (!triedRoutes.contains(candidate) && routeHealth.isAvailable(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    private void finalizePreCommitFailure(AdmittedAttempt admitted, AttemptOutcome outcome, boolean finalizeStep) {
        if (outcome.failureKind() == FailureKind.DEFINITE_RETRYABLE) {
            ledgerService.settlePreCommitRelease(
                    admitted.runId(), admitted.stepId(), admitted.attemptId(),
                    true, outcome.errorClass(), outcome.upstreamStatus(), finalizeStep);
        } else {
            ledgerService.markUnknownHold(
                    admitted.runId(), admitted.stepId(), admitted.attemptId(),
                    resolveAfter(), outcome.errorClass(), finalizeStep);
        }
    }

    private AdmittedAttempt resolveOrAdmit(
            UUID runId,
            String idempotencyKey,
            byte[] requestHmac,
            CanonicalChatRequest chat,
            int inTokensBound,
            String toolsHash,
            HttpServletResponse response) {
        for (int round = 0; round < 2; round++) {
            IdempotencyLookup lookup = ledgerService.lookupIdempotentStep(runId, idempotencyKey, requestHmac);
            switch (lookup.status()) {
                case KEY_REUSE_CONFLICT -> {
                    metrics.recordIdempotency("conflict");
                    ErrorResponses.write(response, ApiError.terminalConflict(
                            "idempotency_key_reuse",
                            "Idempotency-Key was already used with a different request payload"));
                    return null;
                }
                case IN_PROGRESS -> {
                    metrics.recordIdempotency("in_progress");
                    ErrorResponses.write(response, ApiError.stepInProgress(1));
                    return null;
                }
                case SUCCEEDED -> {
                    Optional<CapturedResponse> captured = captureService.loadForReplay(runId, lookup.stepId());
                    if (captured.isPresent()) {
                        metrics.recordIdempotency("replay");
                        writeReplayResponse(response, runId, lookup.stepId(), captured.get());
                        return null;
                    }
                    metrics.recordIdempotency("terminal");
                    ErrorResponses.write(response, ApiError.terminalConflict(
                            "step_already_succeeded",
                            "Step already succeeded and no capture payload is available for replay"));
                    return null;
                }
                case TERMINAL_NO_RETRY -> {
                    metrics.recordIdempotency("terminal");
                    ErrorResponses.write(response, ApiError.terminalConflict(
                            "step_terminal_no_retry",
                            "Step is in terminal state '" + lookup.stepState() + "'; use a new Idempotency-Key"));
                    return null;
                }
                case RETRYABLE_FAILED -> {
                    AdmittedAttempt claimed = ledgerService.claimRetryAttempt(
                            runId, lookup.stepId(), chat.model(), inTokensBound, chat.maxOutputTokens());
                    metrics.recordIdempotency("retry_claimed");
                    return claimed;
                }
                case NOT_FOUND -> {
                    Optional<AdmittedAttempt> admitted = ledgerService.admitNewStep(new AdmissionCommand(
                            runId, idempotencyKey, requestHmac, chat.model(),
                            inTokensBound, chat.maxOutputTokens(), toolsHash));
                    if (admitted.isPresent()) {
                        return admitted.get();
                    }
                }
            }
        }
        ErrorResponses.write(response, ApiError.stepInProgress(1));
        return null;
    }

    private Request buildUpstreamRequest(CanonicalChatRequest chat, AdmittedAttempt admitted) {
        Map<String, Object> outbound = new LinkedHashMap<>(chat.raw());
        outbound.put("model", admitted.route().upstreamModel());

        boolean preferCompletionKey = outbound.containsKey("max_completion_tokens");
        outbound.remove("max_tokens");
        outbound.remove("max_completion_tokens");
        outbound.put(preferCompletionKey ? "max_completion_tokens" : "max_tokens",
                admitted.effectiveMaxOutputTokens());

        if (chat.stream() && !chat.clientRequestedIncludeUsage()) {
            Map<String, Object> existing = CanonicalJson.map(outbound.get("stream_options"));
            Map<String, Object> opts = existing == null ? new LinkedHashMap<>() : new LinkedHashMap<>(existing);
            opts.put("include_usage", true);
            outbound.put("stream_options", opts);
        }

        String baseUrl = admitted.route().providerBaseUrl();
        if (baseUrl.endsWith("/")) {
            baseUrl = baseUrl.substring(0, baseUrl.length() - 1);
        }
        String url = baseUrl + "/chat/completions";
        Request.Builder builder = new Request.Builder()
                .url(url)
                .post(okhttp3.RequestBody.create(CanonicalJson.write(outbound), JSON))
                .header("Accept", chat.stream() ? "text/event-stream" : "application/json");
        String auth = admitted.route().providerAuthPlaintext();
        if (auth != null && !auth.isBlank()) {
            builder.header("Authorization", auth.startsWith("Bearer ") ? auth : "Bearer " + auth);
        }
        return builder.build();
    }

    private OkHttpClient clientForAttempt(AdmittedAttempt admitted) {
        long readMs = Math.max(100L, admitted.idleChunkTimeoutMs());
        return upstreamClient.newBuilder()
                .readTimeout(Duration.ofMillis(readMs))
                .build();
    }

    private AttemptOutcome executeNonStreamingAttempt(
            AdmittedAttempt admitted,
            Call call,
            AtomicReference<String> cancelReason,
            HttpServletResponse response) {
        AttemptTimers timers = startTimers(admitted, call, cancelReason, false);
        try (Response upstream = call.execute()) {
            int status = upstream.code();
            if (!upstream.isSuccessful() || upstream.body() == null) {
                return classifyPreCommitStatus(admitted, status, response);
            }
            byte[] bytes = readBounded(upstream.body().source(), MAX_NON_STREAM_RESPONSE_BYTES);
            if (bytes == null) {
                call.cancel();
                return AttemptOutcome.failover(FailureKind.AMBIGUOUS, "upstream_response_too_large", null,
                        ApiError.upstreamResponseTooLarge());
            }

            Map<String, Object> parsed = CanonicalJson.parseObject(new String(bytes, StandardCharsets.UTF_8));
            Map<String, Object> rawUsage = CanonicalJson.map(parsed.get("usage"));
            CanonicalUsage usage = rawUsage == null ? null : CanonicalUsage.fromOpenAiUsage(rawUsage);
            List<AssembledToolCall> toolCalls = extractNonStreamingToolCalls(parsed);

            // Non-streaming P2-1: ONLY switch Run pin atomically inside settleSuccess AFTER complete
            // usage is verified — never switch pin when returning 502 incomplete_usage!
            if (usage != null && usage.isComplete()) {
                SettlementResult settled = ledgerService.settleSuccess(
                        admitted.runId(), admitted.stepId(), admitted.attemptId(),
                        usage, rawUsage, toolCalls,
                        isFallbackRoute(admitted) ? admitted.runPinnedRouteId() : null,
                        isFallbackRoute(admitted) ? admitted.route() : null);
                if (!settled.applied()) {
                    writePreCommitError(response, ApiError.terminalConflict(
                            "attempt_settlement_lost",
                            "Attempt was already transitioned/reclaimed before settlement completed"));
                    return AttemptOutcome.done();
                }
            } else {
                routeHealth.recordFailure(admitted.route().id());
                ledgerService.settleIncompleteUsage(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                        "interrupted", "interrupted", "incomplete_usage_non_stream");
                writePreCommitError(response, ApiError.upstreamIncomplete("Upstream omitted required complete usage"));
                return AttemptOutcome.done();
            }

            routeHealth.recordSuccess(admitted.route().id());
            if (admitted.captureResponse()) {
                captureService.saveBestEffort(admitted.runId(), admitted.stepId(), "application/json", bytes);
            }

            applyGatewayHeaders(response, admitted);
            response.setStatus(status);
            response.setContentType("application/json");
            response.setContentLength(bytes.length);
            try {
                response.getOutputStream().write(bytes);
                response.flushBuffer();
            } catch (IOException clientGone) {
                log.debug("Client disconnected while writing non-streaming response for step {}", admitted.stepId());
            }
            return AttemptOutcome.done();
        } catch (IOException e) {
            return classifyPreCommitIo(admitted, e, cancelReason.get(), response);
        } catch (ProtocolValidationException e) {
            return AttemptOutcome.failover(FailureKind.AMBIGUOUS, e.code(), null,
                    ApiError.upstreamIncomplete(e.getMessage()));
        } finally {
            timers.cancelAll();
        }
    }

    private AttemptOutcome executeStreamingAttempt(
            CanonicalChatRequest chat,
            AdmittedAttempt admitted,
            Call call,
            AtomicReference<String> cancelReason,
            HttpServletResponse response) {
        AttemptTimers timers = startTimers(admitted, call, cancelReason, true);
        long dispatchStartNanos = System.nanoTime();
        Response upstream = null;
        boolean committed = false;
        boolean clientDisconnected = false;
        boolean holdingDetachedPermit = false;
        List<SseEvent> prelude = new ArrayList<>();
        int preludeBytes = 0;

        try (CaptureBuffer captureBuffer = captureService.newBuffer(admitted.captureResponse())) {
            upstream = call.execute();
            if (!upstream.isSuccessful() || upstream.body() == null) {
                return classifyPreCommitStatus(admitted, upstream.code(), response);
            }
            if (!ledgerService.markPrelude(admitted.attemptId())) {
                call.cancel();
                writePreCommitError(response, ApiError.terminalConflict(
                        "attempt_lease_lost", "Attempt state/lease changed before prelude"));
                return AttemptOutcome.done();
            }

            ChatStreamAssembler assembler = new ChatStreamAssembler();
            SseParser parser = new SseParser();
            BufferedSource source = upstream.body().source();
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            boolean done = false;
            SseEvent doneEvent = null;
            Map<String, Object> lastRawUsage = null;

            while (!done) {
                int read = source.read(buffer, 0, buffer.length);
                if (read == -1) {
                    break;
                }
                List<SseEvent> events;
                try {
                    events = parser.feed(buffer, 0, read);
                } catch (SseLimitException e) {
                    call.cancel();
                    if (!committed) {
                        return AttemptOutcome.failover(FailureKind.AMBIGUOUS, "sse_limit_exceeded", null,
                                new ApiError(502, "sse_limit_exceeded", e.getMessage(),
                                        "upstream_error", null, false, null));
                    }
                    routeHealth.recordFailure(admitted.route().id());
                    ledgerService.settleIncompleteUsage(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                            "interrupted", "interrupted", "sse_limit_exceeded");
                    if (!clientDisconnected) {
                        writeStreamError(response, admitted, "sse_limit_exceeded", e.getMessage());
                    }
                    return AttemptOutcome.done();
                }

                for (SseEvent event : events) {
                    if (event.isDone()) {
                        assembler.markDone();
                        doneEvent = event;
                        done = true;
                        break;
                    }

                    CanonicalChatChunk chunk;
                    try {
                        chunk = chunkParser.parse(event.data());
                    } catch (ProtocolValidationException e) {
                        call.cancel();
                        if (!committed) {
                            return AttemptOutcome.failover(FailureKind.AMBIGUOUS, e.code(), null,
                                    ApiError.upstreamIncomplete("Malformed upstream SSE data before commit"));
                        }
                        routeHealth.recordFailure(admitted.route().id());
                        ledgerService.settleIncompleteUsage(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                                "interrupted", "interrupted", e.code());
                        if (!clientDisconnected) {
                            writeStreamError(response, admitted, e.code(), "Upstream stream error after commit");
                        }
                        return AttemptOutcome.done();
                    }
                    assembler.accept(chunk);
                    if (chunk.usagePresent()) {
                        lastRawUsage = CanonicalJson.map(chunk.raw().get("usage"));
                    }

                    if (!chat.clientRequestedIncludeUsage() && isSyntheticUsageOnlyChunk(chunk)) {
                        continue;
                    }

                    if (!committed) {
                        prelude.add(event);
                        preludeBytes += event.toWire().getBytes(StandardCharsets.UTF_8).length;
                        if (chunk.hasSemanticDelta()) {
                            timers.cancelFirstSemanticTimeout();
                            metrics.recordTtft(System.nanoTime() - dispatchStartNanos);
                            boolean commitOk = isFallbackRoute(admitted)
                                    ? ledgerService.commitWithOptionalPinSwitch(
                                            admitted.runId(), admitted.stepId(), admitted.attemptId(),
                                            admitted.runPinnedRouteId(), admitted.route(), true)
                                    : ledgerService.markStreaming(admitted.attemptId());
                            if (!commitOk) {
                                call.cancel();
                                writePreCommitError(response, ApiError.terminalConflict(
                                        "attempt_lease_lost", "Attempt state/lease changed before commit"));
                                return AttemptOutcome.done();
                            }
                            boolean wroteOk = writePreludeAndCommit(response, admitted, prelude, captureBuffer);
                            committed = true;
                            prelude.clear();
                            preludeBytes = 0;
                            if (!wroteOk) {
                                clientDisconnected = true;
                                if (detachedStreamPermits.tryAcquire()) {
                                    holdingDetachedPermit = true;
                                    detachedStreamContinuedCount.incrementAndGet();
                                    metrics.recordDetachedStream(true);
                                } else {
                                    detachedStreamRejectedCount.incrementAndGet();
                                    metrics.recordDetachedStream(false);
                                    cancelReason.compareAndSet(null, "detached_stream_rejected");
                                    call.cancel();
                                    ledgerService.settleIncompleteUsage(
                                            admitted.runId(), admitted.stepId(), admitted.attemptId(),
                                            "aborted", "aborted", "detached_stream_rejected");
                                    return AttemptOutcome.done();
                                }
                            }
                        } else if (prelude.size() > MAX_PRELUDE_EVENTS || preludeBytes > MAX_PRELUDE_BYTES) {
                            call.cancel();
                            return AttemptOutcome.failover(FailureKind.AMBIGUOUS, "prelude_limit_exceeded", null,
                                    ApiError.preludeLimitExceeded());
                        }
                    } else {
                        byte[] wire = event.toWire().getBytes(StandardCharsets.UTF_8);
                        captureBuffer.append(wire);
                        if (!clientDisconnected && !tryWriteBytes(response, wire)) {
                            clientDisconnected = true;
                            if (detachedStreamPermits.tryAcquire()) {
                                holdingDetachedPermit = true;
                                detachedStreamContinuedCount.incrementAndGet();
                                metrics.recordDetachedStream(true);
                            } else {
                                detachedStreamRejectedCount.incrementAndGet();
                                metrics.recordDetachedStream(false);
                                cancelReason.compareAndSet(null, "detached_stream_rejected");
                                call.cancel();
                                ledgerService.settleIncompleteUsage(
                                        admitted.runId(), admitted.stepId(), admitted.attemptId(),
                                        "aborted", "aborted", "detached_stream_rejected");
                                return AttemptOutcome.done();
                            }
                        }
                    }
                }
            }

            parser.finish();
            assembler.markEof();

            boolean terminalOk = assembler.terminalModeSatisfied(admitted.route().terminalMode());
            boolean usageComplete = assembler.usagePresent()
                    && assembler.usage() != null
                    && assembler.usage().isComplete();

            if (!committed) {
                if (terminalOk && usageComplete) {
                    SettlementResult settled = ledgerService.settleSuccess(
                            admitted.runId(), admitted.stepId(), admitted.attemptId(),
                            assembler.usage(), lastRawUsage, assembler.toolCalls(),
                            isFallbackRoute(admitted) ? admitted.runPinnedRouteId() : null,
                            isFallbackRoute(admitted) ? admitted.route() : null);
                    if (!settled.applied()) {
                        writePreCommitError(response, ApiError.terminalConflict(
                                "attempt_settlement_lost",
                                "Attempt was already transitioned/reclaimed before terminal settlement"));
                        return AttemptOutcome.done();
                    }
                    routeHealth.recordSuccess(admitted.route().id());
                    if (doneEvent != null) {
                        prelude.add(doneEvent);
                    }
                    for (SseEvent e : prelude) {
                        captureBuffer.append(e.toWire().getBytes(StandardCharsets.UTF_8));
                    }
                    if (admitted.captureResponse() && captureBuffer.isCaptureAvailable()) {
                        captureService.saveBestEffort(admitted.runId(), admitted.stepId(),
                                "text/event-stream", captureBuffer.toByteArray());
                    }
                    writePreludeAndCommit(response, admitted, prelude, CaptureBuffer.disabled());
                    return AttemptOutcome.done();
                }
                return AttemptOutcome.failover(FailureKind.AMBIGUOUS, "upstream_incomplete_pre_commit", null,
                        ApiError.upstreamIncomplete("Upstream ended before the first semantic event"));
            }

            if (terminalOk && usageComplete) {
                SettlementResult settled = ledgerService.settleSuccess(
                        admitted.runId(), admitted.stepId(), admitted.attemptId(),
                        assembler.usage(), lastRawUsage, assembler.toolCalls());
                if (!settled.applied()) {
                    if (!clientDisconnected) {
                        writeStreamError(response, admitted, "attempt_settlement_lost",
                                "Attempt settlement could not be applied (reclaimed or cancelled); stream not finalized");
                    }
                    return AttemptOutcome.done();
                }
                routeHealth.recordSuccess(admitted.route().id());
                byte[] doneBytes = (doneEvent != null ? doneEvent.toWire() : "data: [DONE]\n\n")
                        .getBytes(StandardCharsets.UTF_8);
                captureBuffer.append(doneBytes);
                if (admitted.captureResponse() && captureBuffer.isCaptureAvailable()) {
                    captureService.saveBestEffort(admitted.runId(), admitted.stepId(),
                            "text/event-stream", captureBuffer.toByteArray());
                }
                if (!clientDisconnected) {
                    tryWriteBytes(response, doneBytes);
                }
            } else {
                routeHealth.recordFailure(admitted.route().id());
                ledgerService.settleIncompleteUsage(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                        "interrupted", "interrupted",
                        terminalOk ? "incomplete_terminal_usage" : "upstream_interrupted");
                if (!clientDisconnected) {
                    writeStreamError(response, admitted, "upstream_interrupted",
                            "Upstream stream ended without a valid terminal usage contract");
                }
            }
            return AttemptOutcome.done();
        } catch (IOException e) {
            call.cancel();
            String reason = cancelReason.get();
            if (!committed) {
                return classifyPreCommitIo(admitted, e, reason, response);
            }
            boolean isAborted = "run_cancelled".equals(reason) || "detached_stream_rejected".equals(reason);
            String finalState = isAborted ? "aborted" : "interrupted";
            String errClass = reason != null ? reason : "upstream_io_error";
            if (!isAborted) {
                routeHealth.recordFailure(admitted.route().id());
            }
            ledgerService.settleIncompleteUsage(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                    finalState, finalState, errClass);
            if (!clientDisconnected) {
                String code = "run_cancelled".equals(reason) ? "run_cancelled" : "upstream_interrupted";
                writeStreamError(response, admitted, code,
                        "Upstream stream interrupted after commit (" + errClass + ")");
            }
            return AttemptOutcome.done();
        } finally {
            timers.cancelAll();
            if (holdingDetachedPermit) {
                detachedStreamPermits.release();
            }
            if (upstream != null) {
                upstream.close();
            }
        }
    }

    private AttemptOutcome classifyPreCommitStatus(
            AdmittedAttempt admitted, int status, HttpServletResponse response) {
        if (status == 429) {
            return AttemptOutcome.failover(FailureKind.DEFINITE_RETRYABLE, "upstream_429", status,
                    new ApiError(429, "upstream_rate_limited",
                            "Upstream returned 429; retry with same Idempotency-Key",
                            "upstream_error", null, true, 1L));
        }
        if (status >= 400 && status < 500) {
            // Non-transient 4xx: never failover across candidates!
            ledgerService.settlePreCommitRelease(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                    false, "upstream_4xx", status, true);
            if (status == 401 || status == 403) {
                writePreCommitError(response, new ApiError(
                        502, "provider_auth_failed", "Upstream rejected provider credentials",
                        "upstream_error", null, false, null));
            } else {
                writePreCommitError(response, new ApiError(
                        status, "upstream_invalid_request", "Upstream rejected request with HTTP " + status,
                        "upstream_error", null, false, null));
            }
            return AttemptOutcome.done();
        }
        return AttemptOutcome.failover(FailureKind.AMBIGUOUS, "upstream_" + status, status,
                ApiError.upstreamError(status, "Upstream chat completion failed"));
    }

    private AttemptOutcome classifyPreCommitIo(
            AdmittedAttempt admitted, IOException e, String cancelReason, HttpServletResponse response) {
        if ("run_cancelled".equals(cancelReason)) {
            ledgerService.markUnknownHold(admitted.runId(), admitted.stepId(), admitted.attemptId(),
                    resolveAfter(), "run_cancelled", true);
            writePreCommitError(response, ApiError.terminalConflict(
                    "run_cancelled", "Run was cancelled while attempt was in flight"));
            return AttemptOutcome.done();
        }
        if ("attempt_lease_lost".equals(cancelReason)) {
            writePreCommitError(response, ApiError.terminalConflict(
                    "attempt_lease_lost", "Attempt lease was lost or reclaimed while in flight"));
            return AttemptOutcome.done();
        }
        if (cancelReason == null && (e instanceof ConnectException || e instanceof UnknownHostException)) {
            return AttemptOutcome.failover(FailureKind.DEFINITE_RETRYABLE, "connect_failed", null,
                    new ApiError(503, "upstream_connect_failed",
                            "Could not connect to upstream; retry with same Idempotency-Key",
                            "upstream_error", null, true, 1L));
        }
        String errClass = cancelReason != null ? cancelReason : "upstream_ambiguous_io";
        return AttemptOutcome.failover(FailureKind.AMBIGUOUS, errClass, null,
                new ApiError(504, "upstream_timeout",
                        "Upstream failed ambiguously after dispatch (" + errClass + ")",
                        "upstream_error", null, false, null));
    }

    private AttemptTimers startTimers(
            AdmittedAttempt admitted,
            Call call,
            AtomicReference<String> cancelReason,
            boolean streaming) {
        long deadlineDelayMs = Math.max(1L, Duration.between(Instant.now(), admitted.attemptDeadline()).toMillis());
        ScheduledFuture<?> deadlineTask = timerScheduler.schedule(() -> {
            cancelReason.compareAndSet(null, "attempt_deadline_exceeded");
            call.cancel();
        }, deadlineDelayMs, TimeUnit.MILLISECONDS);

        ScheduledFuture<?> firstSemanticTask = null;
        if (streaming && admitted.firstSemanticTimeoutMs() > 0) {
            firstSemanticTask = timerScheduler.schedule(() -> {
                cancelReason.compareAndSet(null, "first_semantic_timeout");
                call.cancel();
            }, admitted.firstSemanticTimeoutMs(), TimeUnit.MILLISECONDS);
        }

        long renewIntervalMs = Math.max(1000L, (props.getLease().getTtlSeconds() * 1000L) / 3L);
        ScheduledFuture<?> leaseTask = timerScheduler.scheduleAtFixedRate(
                () -> leaseExecutor.execute(() -> {
                    try {
                        boolean renewed = ledgerService.renewLease(admitted.attemptId());
                        if (!renewed) {
                            cancelReason.compareAndSet(null, "attempt_lease_lost");
                            call.cancel();
                        }
                    } catch (RuntimeException ex) {
                        log.warn("Lease renewal failed for attempt {}: {}", admitted.attemptId(), ex.getMessage());
                    }
                }),
                renewIntervalMs, renewIntervalMs, TimeUnit.MILLISECONDS);

        return new AttemptTimers(deadlineTask, firstSemanticTask, leaseTask);
    }

    private static boolean isFallbackRoute(AdmittedAttempt admitted) {
        return admitted.runPinnedRouteId() != null && !admitted.runPinnedRouteId().equals(admitted.route().id());
    }

    private Instant resolveAfter() {
        return Instant.now().plusSeconds(props.getLease().getResolveGraceSeconds());
    }

    private static boolean writePreludeAndCommit(
            HttpServletResponse response,
            AdmittedAttempt admitted,
            List<SseEvent> events,
            CaptureBuffer captureBuffer) {
        applyGatewayHeaders(response, admitted);
        response.setStatus(200);
        response.setContentType("text/event-stream; charset=UTF-8");
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("X-Accel-Buffering", "no");
        boolean allOk = true;
        for (SseEvent event : events) {
            byte[] wire = event.toWire().getBytes(StandardCharsets.UTF_8);
            captureBuffer.append(wire);
            if (allOk && !tryWriteBytes(response, wire)) {
                allOk = false;
            }
        }
        return allOk;
    }

    private static boolean tryWriteBytes(HttpServletResponse response, byte[] bytes) {
        try {
            response.getOutputStream().write(bytes);
            response.flushBuffer();
            return true;
        } catch (IOException clientGone) {
            return false;
        }
    }

    private static void applyGatewayHeaders(HttpServletResponse response, AdmittedAttempt admitted) {
        response.setHeader("X-Run-Id", admitted.runId().toString());
        response.setHeader("X-Step-Id", admitted.stepId().toString());
        response.setHeader("X-RunLedger-Attempt", Integer.toString(admitted.attemptNo()));
        response.setHeader("X-RunLedger-Route", admitted.route().name());
        response.setHeader("X-RunLedger-Run-Remaining-Steps", Long.toString(admitted.runRemainingStepsSnapshot()));
        response.setHeader("X-RunLedger-Run-Remaining-Micros", Long.toString(admitted.runRemainingMicrosSnapshot()));
        if (admitted.outputClamped()) {
            response.setHeader("X-RunLedger-Output-Clamped", "true");
            response.setHeader("X-RunLedger-Effective-Max-Output", Integer.toString(admitted.effectiveMaxOutputTokens()));
        }
        if (admitted.loopSignalHeader() != null) {
            response.setHeader("X-RunLedger-Loop-Signal", admitted.loopSignalHeader());
        }
    }

    private static void writeReplayResponse(
            HttpServletResponse response, UUID runId, UUID stepId, CapturedResponse captured) {
        response.setStatus(200);
        response.setHeader("X-Run-Id", runId.toString());
        response.setHeader("X-Step-Id", stepId.toString());
        response.setHeader("Idempotency-Replayed", "true");
        response.setContentType(captured.contentType());
        response.setContentLength(captured.plaintext().length);
        try {
            response.getOutputStream().write(captured.plaintext());
            response.flushBuffer();
        } catch (IOException ignored) {
            // Client gone.
        }
    }

    private static void writePreCommitError(HttpServletResponse response, ApiError error) {
        if (response.isCommitted()) {
            return;
        }
        response.reset();
        ErrorResponses.write(response, error);
    }

    private static void writeStreamError(
            HttpServletResponse response, AdmittedAttempt admitted, String code, String message) {
        try {
            Map<String, Object> inner = new LinkedHashMap<>();
            inner.put("message", message);
            inner.put("type", "runledger_stream_error");
            inner.put("code", code);
            inner.put("run_id", admitted.runId().toString());
            inner.put("step_id", admitted.stepId().toString());
            inner.put("attempt", admitted.attemptNo());
            Map<String, Object> root = new LinkedHashMap<>();
            root.put("error", inner);
            String frame = "data: " + CanonicalJson.write(root) + "\n\n";
            response.getOutputStream().write(frame.getBytes(StandardCharsets.UTF_8));
            response.flushBuffer();
        } catch (IOException ignored) {
            // Client gone; no [DONE] must be sent.
        }
    }

    private static UUID parseRunId(String header) {
        if (header == null || header.isBlank()) {
            throw new LedgerException(ApiError.invalidRequest(
                    "run_id_required", "X-Run-Id", "Governed /v1/chat/completions requires an X-Run-Id header"));
        }
        try {
            return UUID.fromString(header.trim());
        } catch (IllegalArgumentException e) {
            throw new LedgerException(ApiError.invalidRequest(
                    "invalid_run_id", "X-Run-Id", "X-Run-Id must be a valid UUID"));
        }
    }

    private static boolean isSyntheticUsageOnlyChunk(CanonicalChatChunk chunk) {
        return chunk.usagePresent() && chunk.choices().isEmpty();
    }

    private static byte[] readBounded(BufferedSource source, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, 8192));
        byte[] buf = new byte[READ_BUFFER_BYTES];
        int total = 0;
        int read;
        while ((read = source.read(buf, 0, buf.length)) != -1) {
            total += read;
            if (total > maxBytes) {
                return null;
            }
            out.write(buf, 0, read);
        }
        return out.toByteArray();
    }

    private static List<AssembledToolCall> extractNonStreamingToolCalls(Map<String, Object> body) {
        List<Object> choices = CanonicalJson.list(body.get("choices"));
        if (choices == null || choices.isEmpty()) {
            return List.of();
        }
        Map<String, Object> firstChoice = CanonicalJson.map(choices.getFirst());
        if (firstChoice == null) {
            return List.of();
        }
        Map<String, Object> message = CanonicalJson.map(firstChoice.get("message"));
        if (message == null) {
            return List.of();
        }
        List<Object> rawCalls = CanonicalJson.list(message.get("tool_calls"));
        if (rawCalls == null || rawCalls.isEmpty()) {
            return List.of();
        }
        List<AssembledToolCall> result = new ArrayList<>(rawCalls.size());
        for (int i = 0; i < rawCalls.size(); i++) {
            Map<String, Object> call = CanonicalJson.map(rawCalls.get(i));
            if (call == null) continue;
            Map<String, Object> fn = CanonicalJson.map(call.get("function"));
            String name = fn == null ? "" : CanonicalJson.string(fn.get("name"));
            String args = fn == null ? "" : CanonicalJson.string(fn.get("arguments"));
            result.add(new AssembledToolCall(
                    i,
                    CanonicalJson.string(call.get("id")),
                    CanonicalJson.string(call.get("type")),
                    name == null ? "" : name,
                    args == null ? "" : args));
        }
        return List.copyOf(result);
    }

    private enum FailureKind {
        DEFINITE_RETRYABLE,
        AMBIGUOUS
    }

    private record AttemptOutcome(
            boolean finished,
            FailureKind failureKind,
            String errorClass,
            Integer upstreamStatus,
            ApiError error) {

        static AttemptOutcome done() {
            return new AttemptOutcome(true, null, null, null, null);
        }

        static AttemptOutcome failover(FailureKind kind, String errorClass, Integer upstreamStatus, ApiError error) {
            return new AttemptOutcome(false, kind, errorClass, upstreamStatus, error);
        }
    }

    private record AttemptTimers(
            ScheduledFuture<?> deadlineTask,
            ScheduledFuture<?> firstSemanticTask,
            ScheduledFuture<?> leaseTask) {

        void cancelFirstSemanticTimeout() {
            if (firstSemanticTask != null) {
                firstSemanticTask.cancel(false);
            }
        }

        void cancelAll() {
            if (deadlineTask != null) deadlineTask.cancel(false);
            if (firstSemanticTask != null) firstSemanticTask.cancel(false);
            if (leaseTask != null) leaseTask.cancel(false);
        }
    }
}
