package com.runledger.api;

import com.runledger.ledger.LedgerException;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.ProtocolValidationException;
import com.runledger.run.RunService;
import com.runledger.run.RunService.CreateRunRequest;
import com.runledger.run.RunService.CreatedRun;
import com.runledger.security.AuthService;
import com.runledger.security.AuthService.AuthenticatedKey;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Run lifecycle endpoints: POST /v1/runs, GET /v1/runs/{id}, complete, cancel. */
@RestController
@RequestMapping("/v1/runs")
public class RunController {

    private final AuthService authService;
    private final RunService runService;

    public RunController(AuthService authService, RunService runService) {
        this.authService = authService;
        this.runService = runService;
    }

    @PostMapping
    public void createRun(@RequestBody(required = false) byte[] body,
                          HttpServletRequest request,
                          HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            String raw = body == null ? "" : new String(body, StandardCharsets.UTF_8);
            Map<String, Object> json = CanonicalJson.parseObject(raw);
            CreateRunRequest createReq = parseCreateRunRequest(json);
            CreatedRun created = runService.createRun(caller, createReq);

            Map<String, Object> out = new LinkedHashMap<>();
            out.put("id", created.runId().toString());
            out.put("state", created.state());
            out.put("budget", Map.of(
                    "limit_micros", created.limitMicros(),
                    "currency", created.currency()));
            out.put("limits", Map.of(
                    "max_steps", created.maxSteps(),
                    "deadline_at", created.deadlineAt().toString()));
            out.put("routing", Map.of(
                    "alias", created.modelAlias(),
                    "mode", "pin"));
            out.put("loop_guard", Map.of("mode", created.loopGuardMode()));
            if (created.runScopedKey() != null) {
                out.put("run_scoped_key", created.runScopedKey().rawToken());
                response.setHeader("Cache-Control", "no-store");
                response.setHeader("Pragma", "no-cache");
            }
            writeJson(response, 201, out);
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        } catch (ProtocolValidationException e) {
            ErrorResponses.write(response, ApiError.invalidRequest(e.code(), null, e.getMessage()));
        }
    }

    @GetMapping("/{id}")
    public void getRun(@PathVariable("id") String id,
                       HttpServletRequest request,
                       HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            UUID runId = parseUuid(id);
            Map<String, Object> summary = runService.getRunSummary(caller, runId);
            writeJson(response, 200, summary);
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        }
    }

    @GetMapping("/{id}/steps")
    public void getRunSteps(@PathVariable("id") String id,
                            HttpServletRequest request,
                            HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            UUID runId = parseUuid(id);
            writeJson(response, 200, runService.getRunSteps(caller, runId));
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        }
    }

    @GetMapping("/{id}/events")
    public void getRunEvents(@PathVariable("id") String id,
                             @RequestParam(name = "limit", defaultValue = "100") int limit,
                             HttpServletRequest request,
                             HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            UUID runId = parseUuid(id);
            writeJson(response, 200, runService.getRunEvents(caller, runId, limit));
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        }
    }

    @GetMapping("/{id}/ledger")
    public void getRunLedger(@PathVariable("id") String id,
                             HttpServletRequest request,
                             HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            UUID runId = parseUuid(id);
            writeJson(response, 200, runService.getRunLedger(caller, runId));
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        }
    }

    @PostMapping("/{id}/complete")
    public void completeRun(@PathVariable("id") String id,
                            HttpServletRequest request,
                            HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            UUID runId = parseUuid(id);
            runService.completeRun(caller, runId);
            writeJson(response, 200, Map.of("id", runId.toString(), "state", "completed"));
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        }
    }

    @PostMapping("/{id}/cancel")
    public void cancelRun(@PathVariable("id") String id,
                          HttpServletRequest request,
                          HttpServletResponse response) {
        try {
            AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
            UUID runId = parseUuid(id);
            runService.cancelRun(caller, runId);
            writeJson(response, 200, Map.of("id", runId.toString(), "state", "cancelled"));
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        }
    }

    private static CreateRunRequest parseCreateRunRequest(Map<String, Object> json) {
        String agent = CanonicalJson.string(json.get("agent"));
        if (agent == null || agent.isBlank()) {
            throw new ProtocolValidationException("invalid_request", "agent is required");
        }
        Map<String, Object> budget = CanonicalJson.map(json.get("budget"));
        if (budget == null || budget.get("limit_micros") == null) {
            throw new ProtocolValidationException("invalid_request", "budget.limit_micros is required");
        }
        Long limitMicros = CanonicalJson.strictLong(budget.get("limit_micros"), "budget.limit_micros");
        String currency = CanonicalJson.string(budget.get("currency"));
        if (currency != null && !currency.matches("^[A-Z]{3}$")) {
            throw new ProtocolValidationException("invalid_request", "budget.currency must be a 3-letter ISO code");
        }

        Map<String, Object> limits = CanonicalJson.map(json.get("limits"));
        if (limits == null) {
            throw new ProtocolValidationException("invalid_request", "limits is required");
        }
        Integer maxSteps = CanonicalJson.strictInt(limits.get("max_steps"), "limits.max_steps");
        Integer deadlineSec = CanonicalJson.strictInt(limits.get("deadline_seconds"), "limits.deadline_seconds");
        Integer idleTtlSec = CanonicalJson.strictInt(limits.get("idle_ttl_seconds"), "limits.idle_ttl_seconds");
        if (maxSteps == null || deadlineSec == null) {
            throw new ProtocolValidationException("invalid_request",
                    "limits.max_steps and limits.deadline_seconds are required");
        }
        if (idleTtlSec != null && idleTtlSec <= 0) {
            throw new ProtocolValidationException("invalid_request", "limits.idle_ttl_seconds must be > 0");
        }

        Map<String, Object> routing = CanonicalJson.map(json.get("routing"));
        String alias = routing == null ? null : CanonicalJson.string(routing.get("alias"));
        if (alias == null || alias.isBlank()) {
            throw new ProtocolValidationException("invalid_request", "routing.alias is required");
        }

        boolean captureResponse = true;
        Object rawCapture = json.get("capture");
        if (rawCapture != null) {
            Map<String, Object> capture = CanonicalJson.map(rawCapture);
            if (capture == null) {
                throw new ProtocolValidationException("invalid_request", "capture must be an object");
            }
            if (capture.containsKey("response")) {
                Object respVal = capture.get("response");
                if (respVal == null) {
                    throw new ProtocolValidationException("invalid_request", "capture.response must be a boolean");
                }
                captureResponse = Boolean.TRUE.equals(CanonicalJson.strictBool(respVal, "capture.response"));
            }
        }

        String loopMode = null;
        Integer loopWindow = null;
        Integer loopThreshold = null;
        Object rawLoop = json.get("loop_guard");
        if (rawLoop != null) {
            Map<String, Object> loop = CanonicalJson.map(rawLoop);
            if (loop == null) {
                throw new ProtocolValidationException("invalid_request", "loop_guard must be an object");
            }
            if (loop.containsKey("mode")) {
                loopMode = CanonicalJson.string(loop.get("mode"));
                if (!"off".equals(loopMode) && !"warn".equals(loopMode) && !"block".equals(loopMode)) {
                    throw new ProtocolValidationException("invalid_request",
                            "loop_guard.mode must be one of off, warn, block");
                }
            }
            loopWindow = CanonicalJson.strictInt(loop.get("window"), "loop_guard.window");
            loopThreshold = CanonicalJson.strictInt(loop.get("threshold"), "loop_guard.threshold");
            if (loopWindow != null && (loopWindow < 1 || loopWindow > 100)) {
                throw new ProtocolValidationException("invalid_request", "loop_guard.window must be between 1 and 100");
            }
            if (loopThreshold != null && (loopThreshold < 2 || loopThreshold > 20)) {
                throw new ProtocolValidationException("invalid_request", "loop_guard.threshold must be between 2 and 20");
            }
            if (loopWindow != null && loopThreshold != null && loopThreshold > loopWindow) {
                throw new ProtocolValidationException("invalid_request", "loop_guard.threshold must be <= loop_guard.window");
            }
        }

        Boolean mintKey = CanonicalJson.strictBool(json.get("mint_run_scoped_key"), "mint_run_scoped_key");
        Object rawMeta = json.get("metadata");
        Map<String, Object> metadata = null;
        if (rawMeta != null) {
            metadata = CanonicalJson.map(rawMeta);
            if (metadata == null) {
                throw new ProtocolValidationException("invalid_request", "metadata must be an object");
            }
        }

        return new CreateRunRequest(
                agent, alias, limitMicros, currency, maxSteps, deadlineSec, idleTtlSec,
                captureResponse, loopMode, loopWindow, loopThreshold,
                Boolean.TRUE.equals(mintKey), metadata);
    }

    private static UUID parseUuid(String value) {
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            throw new LedgerException(ApiError.invalidRequest("invalid_run_id", "id", "Invalid Run UUID: " + value));
        }
    }

    private static void writeJson(HttpServletResponse response, int status, Object payload) {
        byte[] bytes = CanonicalJson.write(payload).getBytes(StandardCharsets.UTF_8);
        response.setStatus(status);
        response.setContentType("application/json");
        response.setCharacterEncoding("UTF-8");
        response.setContentLength(bytes.length);
        try {
            response.getOutputStream().write(bytes);
            response.flushBuffer();
        } catch (IOException ignored) {
            // Client gone.
        }
    }
}
