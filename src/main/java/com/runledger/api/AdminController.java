package com.runledger.api;

import com.runledger.config.RunLedgerProperties;
import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.ledger.LedgerException;
import com.runledger.ledger.LedgerReconciler;
import com.runledger.ledger.LedgerReconciler.AccountRebuildResult;
import com.runledger.protocol.CanonicalJson;
import com.runledger.protocol.ProtocolValidationException;
import com.runledger.protocol.TerminalMode;
import com.runledger.security.AuthService;
import com.runledger.security.AuthService.AuthenticatedKey;
import com.runledger.security.CryptoService;
import com.runledger.security.OutboundUrlValidator;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Control-plane Admin HTTP API with two explicit trust boundaries (FR-12, FR-13, C12, ADR-0009):
 *
 * <ul>
 *   <li><strong>Platform Operator</strong> ({@code runledger.admin.operator-token}, fail-closed if
 *       blank): exclusively owns global resources — Tenants, initial tenant admin key bootstrap,
 *       Providers (with SSRF validation), PriceBooks, and Routes.</li>
 *   <li><strong>Tenant Admin</strong> (non-run-scoped API key with {@code admin:write}/{@code admin:read}):
 *       strictly scoped to {@code caller.tenantId()} for Projects, budget account epochs, Routing
 *       Policies, API keys, reconciliation, and tenant-scoped audit logs.</li>
 * </ul>
 */
@RestController
@RequestMapping("/v1/admin")
public class AdminController {

    private final AuthService authService;
    private final ControlPlaneService controlPlane;
    private final LedgerReconciler reconciler;
    private final OutboundUrlValidator urlValidator;
    private final CryptoService crypto;
    private final RunLedgerProperties props;

    public AdminController(
            AuthService authService,
            ControlPlaneService controlPlane,
            LedgerReconciler reconciler,
            OutboundUrlValidator urlValidator,
            CryptoService crypto,
            RunLedgerProperties props) {
        this.authService = authService;
        this.controlPlane = controlPlane;
        this.reconciler = reconciler;
        this.urlValidator = urlValidator;
        this.crypto = crypto;
        this.props = props;
    }

    // -----------------------------------------------------------------------
    // Platform Operator endpoints (global resources; tenant keys rejected 403)
    // -----------------------------------------------------------------------

    @PostMapping("/tenants")
    public void createTenant(@RequestBody(required = false) byte[] body,
                             HttpServletRequest request,
                             HttpServletResponse response) {
        handle(response, () -> {
            requirePlatformOperator(request);
            Map<String, Object> json = parseBody(body);
            String name = requireNonBlank(json, "name");
            UUID id = controlPlane.createTenant(name);
            controlPlane.recordAdminAudit("platform_operator", "create_tenant", "tenant", id.toString(),
                    Map.of("tenant_id", id.toString(), "name", name));
            writeJson(response, 201, Map.of("id", id.toString(), "name", name));
        });
    }

    @PostMapping("/tenants/{tenantId}/admin-keys")
    public void bootstrapTenantAdminKey(@PathVariable("tenantId") String rawTenantId,
                                        @RequestBody(required = false) byte[] body,
                                        HttpServletRequest request,
                                        HttpServletResponse response) {
        handle(response, () -> {
            requirePlatformOperator(request);
            UUID tenantId = parseUuid(rawTenantId, "tenantId");
            if (!controlPlane.tenantExists(tenantId)) {
                throw new LedgerException(new ApiError(
                        404, "tenant_not_found", "Tenant not found: " + tenantId,
                        "invalid_request_error", "tenantId", false, null));
            }
            Map<String, Object> json = parseBody(body);
            String name = CanonicalJson.string(json.get("name"));
            if (name == null || name.isBlank()) {
                name = "tenant-admin";
            }
            List<String> scopes = List.of("admin:write", "admin:read", "runs:read");
            MintedApiKey key = controlPlane.createApiKey(
                    tenantId, null, name, scopes, null, null, null, null, null, null);
            controlPlane.recordAdminAudit("platform_operator", "bootstrap_tenant_admin_key", "api_key", key.id().toString(),
                    Map.of("tenant_id", tenantId.toString(), "prefix", key.prefix(), "scopes", scopes));
            setNoStoreHeaders(response);
            writeJson(response, 201, Map.of(
                    "id", key.id().toString(),
                    "tenant_id", tenantId.toString(),
                    "prefix", key.prefix(),
                    "token", key.rawToken(),
                    "scopes", scopes));
        });
    }

    @PostMapping("/providers")
    public void createProvider(@RequestBody(required = false) byte[] body,
                               HttpServletRequest request,
                               HttpServletResponse response) {
        handle(response, () -> {
            requirePlatformOperator(request);
            Map<String, Object> json = parseBody(body);
            String name = requireNonBlank(json, "name");
            String baseUrl = requireNonBlank(json, "base_url");
            urlValidator.validateProviderBaseUrl(baseUrl);
            String authSecret = CanonicalJson.string(json.get("auth_secret"));
            if (authSecret == null) {
                authSecret = "";
            }
            Integer timeoutMs = CanonicalJson.strictInt(json.get("request_timeout_ms"), "request_timeout_ms");
            int effectiveTimeout = timeoutMs == null ? 60_000 : timeoutMs;
            if (effectiveTimeout <= 0) {
                throw new ProtocolValidationException("invalid_request", "request_timeout_ms must be > 0");
            }
            UUID id = controlPlane.createProvider(name, baseUrl, authSecret, effectiveTimeout);
            controlPlane.recordAdminAudit("platform_operator", "create_provider", "provider", id.toString(),
                    Map.of("name", name, "base_url", baseUrl, "request_timeout_ms", effectiveTimeout));
            writeJson(response, 201, Map.of(
                    "id", id.toString(),
                    "name", name,
                    "base_url", baseUrl,
                    "kind", "openai_chat_v1"));
        });
    }

    @PostMapping("/price-books")
    public void createPriceBook(@RequestBody(required = false) byte[] body,
                                HttpServletRequest request,
                                HttpServletResponse response) {
        handle(response, () -> {
            requirePlatformOperator(request);
            Map<String, Object> json = parseBody(body);
            String name = requireNonBlank(json, "name");
            Integer version = CanonicalJson.strictInt(json.get("version"), "version");
            if (version == null || version <= 0) {
                throw new ProtocolValidationException("invalid_request", "version must be > 0");
            }
            String currency = CanonicalJson.string(json.get("currency"));
            if (currency == null || currency.isBlank()) {
                currency = "USD";
            }
            if (!currency.matches("^[A-Z]{3}$")) {
                throw new ProtocolValidationException("invalid_request", "currency must be a 3-letter ISO code");
            }
            Long inRate = CanonicalJson.strictLong(json.get("input_micros_per_mtok"), "input_micros_per_mtok");
            Long outRate = CanonicalJson.strictLong(json.get("output_micros_per_mtok"), "output_micros_per_mtok");
            Long cacheRead = CanonicalJson.strictLong(json.get("cache_read_micros_per_mtok"), "cache_read_micros_per_mtok");
            Long cacheWrite = CanonicalJson.strictLong(json.get("cache_write_micros_per_mtok"), "cache_write_micros_per_mtok");
            if (inRate == null || inRate < 0 || outRate == null || outRate < 0) {
                throw new ProtocolValidationException("invalid_request", "input/output micros_per_mtok must be >= 0");
            }
            UUID id = controlPlane.createPriceBook(name, version, currency, inRate, outRate, cacheRead, cacheWrite);
            controlPlane.recordAdminAudit("platform_operator", "create_price_book", "price_book", id.toString(),
                    Map.of("name", name, "version", version, "currency", currency));
            writeJson(response, 201, Map.of(
                    "id", id.toString(),
                    "name", name,
                    "version", version,
                    "currency", currency));
        });
    }

    @PostMapping("/routes")
    public void createRoute(@RequestBody(required = false) byte[] body,
                            HttpServletRequest request,
                            HttpServletResponse response) {
        handle(response, () -> {
            requirePlatformOperator(request);
            Map<String, Object> json = parseBody(body);
            UUID providerId = parseUuid(requireNonBlank(json, "provider_id"), "provider_id");
            String name = requireNonBlank(json, "name");
            String upstreamModel = requireNonBlank(json, "upstream_model");
            String modeRaw = CanonicalJson.string(json.get("terminal_mode"));
            TerminalMode terminalMode = modeRaw == null || modeRaw.isBlank()
                    ? TerminalMode.REQUIRE_DONE
                    : TerminalMode.fromWireName(modeRaw);
            Integer maxIn = CanonicalJson.strictInt(json.get("max_input_tokens"), "max_input_tokens");
            Integer maxOut = CanonicalJson.strictInt(json.get("max_output_tokens"), "max_output_tokens");
            Integer ctxWin = CanonicalJson.strictInt(json.get("context_window_tokens"), "context_window_tokens");
            UUID priceBookId = parseUuid(requireNonBlank(json, "price_book_id"), "price_book_id");
            String cacheDomain = requireNonBlank(json, "cache_domain");
            int effMaxIn = maxIn == null ? 128_000 : maxIn;
            int effMaxOut = maxOut == null ? 16_384 : maxOut;
            int effCtx = ctxWin == null ? effMaxIn : ctxWin;
            if (effMaxIn <= 0 || effMaxOut <= 0 || effCtx <= 0) {
                throw new ProtocolValidationException("invalid_request", "token limits must be > 0");
            }
            UUID id = controlPlane.createRoute(
                    providerId, name, upstreamModel, terminalMode,
                    effMaxIn, effMaxOut, effCtx, priceBookId, cacheDomain);
            controlPlane.recordAdminAudit("platform_operator", "create_route", "route", id.toString(),
                    Map.of("name", name, "provider_id", providerId.toString(),
                            "upstream_model", upstreamModel, "cache_domain", cacheDomain));
            writeJson(response, 201, Map.of(
                    "id", id.toString(),
                    "name", name,
                    "upstream_model", upstreamModel,
                    "cache_domain", cacheDomain));
        });
    }

    // -----------------------------------------------------------------------
    // Tenant Admin endpoints (strictly scoped to caller.tenantId())
    // -----------------------------------------------------------------------

    @PostMapping("/projects")
    public void createProject(@RequestBody(required = false) byte[] body,
                              HttpServletRequest request,
                              HttpServletResponse response) {
        handle(response, () -> {
            AuthenticatedKey caller = requireTenantAdmin(request, true);
            Map<String, Object> json = parseBody(body);
            String name = requireNonBlank(json, "name");
            UUID id = controlPlane.createProject(caller.tenantId(), name);
            controlPlane.recordAdminAudit(actorFor(caller), "create_project", "project", id.toString(),
                    Map.of("tenant_id", caller.tenantId().toString(), "name", name));
            writeJson(response, 201, Map.of(
                    "id", id.toString(),
                    "tenant_id", caller.tenantId().toString(),
                    "name", name));
        });
    }

    @PostMapping("/budget-accounts/rotate")
    public void rotateBudgetAccount(@RequestBody(required = false) byte[] body,
                                    HttpServletRequest request,
                                    HttpServletResponse response) {
        handle(response, () -> {
            AuthenticatedKey caller = requireTenantAdmin(request, true);
            Map<String, Object> json = parseBody(body);
            String scopeType = requireNonBlank(json, "scope_type");
            if (!"tenant".equals(scopeType) && !"project".equals(scopeType)) {
                throw new ProtocolValidationException("invalid_request", "scope_type must be 'tenant' or 'project'");
            }
            UUID scopeId;
            if ("tenant".equals(scopeType)) {
                String rawScope = CanonicalJson.string(json.get("scope_id"));
                if (rawScope != null && !rawScope.isBlank()) {
                    scopeId = parseUuid(rawScope, "scope_id");
                    if (!scopeId.equals(caller.tenantId())) {
                        throw new LedgerException(new ApiError(
                                403, "forbidden", "Cannot rotate another tenant's budget account",
                                "auth_error", "scope_id", false, null));
                    }
                } else {
                    scopeId = caller.tenantId();
                }
            } else {
                scopeId = parseUuid(requireNonBlank(json, "scope_id"), "scope_id");
                if (!controlPlane.projectBelongsToTenant(caller.tenantId(), scopeId)) {
                    throw new LedgerException(new ApiError(
                            403, "forbidden", "Project does not belong to caller tenant",
                            "auth_error", "scope_id", false, null));
                }
            }
            String currency = CanonicalJson.string(json.get("currency"));
            if (currency == null || currency.isBlank()) {
                currency = "USD";
            }
            if (!currency.matches("^[A-Z]{3}$")) {
                throw new ProtocolValidationException("invalid_request", "currency must be a 3-letter ISO code");
            }
            Long limitMicros = CanonicalJson.strictLong(json.get("limit_micros"), "limit_micros");
            if (limitMicros != null && limitMicros < 0) {
                throw new ProtocolValidationException("invalid_request", "limit_micros must be >= 0 or null");
            }
            UUID id = controlPlane.rotateAccountEpoch(scopeType, scopeId, currency, limitMicros);
            Map<String, Object> auditPayload = new LinkedHashMap<>();
            auditPayload.put("tenant_id", caller.tenantId().toString());
            auditPayload.put("scope_type", scopeType);
            auditPayload.put("scope_id", scopeId.toString());
            auditPayload.put("currency", currency);
            auditPayload.put("limit_micros", limitMicros);
            controlPlane.recordAdminAudit(actorFor(caller), "rotate_budget_account", "budget_account", id.toString(), auditPayload);

            Map<String, Object> out = new LinkedHashMap<>();
            out.put("id", id.toString());
            out.put("scope_type", scopeType);
            out.put("scope_id", scopeId.toString());
            out.put("currency", currency);
            out.put("limit_micros", limitMicros);
            writeJson(response, 201, out);
        });
    }

    @PostMapping("/routing-policies")
    public void createRoutingPolicy(@RequestBody(required = false) byte[] body,
                                    HttpServletRequest request,
                                    HttpServletResponse response) {
        handle(response, () -> {
            AuthenticatedKey caller = requireTenantAdmin(request, true);
            Map<String, Object> json = parseBody(body);
            String name = requireNonBlank(json, "name");
            String alias = requireNonBlank(json, "alias");
            Boolean allowFallback = CanonicalJson.strictBool(json.get("allow_fallback"), "allow_fallback");
            Integer maxAttempts = CanonicalJson.strictInt(json.get("max_attempts"), "max_attempts");
            Boolean allowClamp = CanonicalJson.strictBool(json.get("allow_output_clamp"), "allow_output_clamp");
            Integer defaultOut = CanonicalJson.strictInt(json.get("default_max_output_tokens"), "default_max_output_tokens");
            Integer capOut = CanonicalJson.strictInt(json.get("max_output_tokens_cap"), "max_output_tokens_cap");
            Integer minOut = CanonicalJson.strictInt(json.get("min_output_tokens"), "min_output_tokens");
            String loopMode = CanonicalJson.string(json.get("loop_guard_mode"));
            Integer loopWindow = CanonicalJson.strictInt(json.get("loop_guard_window"), "loop_guard_window");
            Integer loopThreshold = CanonicalJson.strictInt(json.get("loop_guard_threshold"), "loop_guard_threshold");

            List<Object> rawCandidates = CanonicalJson.list(json.get("candidate_route_ids"));
            if (rawCandidates == null || rawCandidates.isEmpty()) {
                throw new ProtocolValidationException("invalid_request", "candidate_route_ids must be a non-empty array");
            }
            List<UUID> candidateIds = new ArrayList<>(rawCandidates.size());
            for (Object item : rawCandidates) {
                String s = CanonicalJson.string(item);
                if (s == null || s.isBlank()) {
                    throw new ProtocolValidationException("invalid_request", "candidate_route_ids must contain UUID strings");
                }
                candidateIds.add(parseUuid(s, "candidate_route_ids"));
            }

            String effLoopMode = loopMode == null || loopMode.isBlank() ? "warn" : loopMode;
            int effLoopWin = loopWindow == null ? 8 : loopWindow;
            int effLoopThresh = loopThreshold == null ? 3 : loopThreshold;
            if (!"off".equals(effLoopMode) && !"warn".equals(effLoopMode) && !"block".equals(effLoopMode)) {
                throw new ProtocolValidationException("invalid_request", "loop_guard_mode must be off, warn, or block");
            }
            if (effLoopWin < 1 || effLoopWin > 100 || effLoopThresh < 2 || effLoopThresh > 20 || effLoopThresh > effLoopWin) {
                throw new ProtocolValidationException("invalid_request", "invalid loop_guard window/threshold bounds");
            }
            int effDefaultOut = defaultOut == null ? 2048 : defaultOut;
            int effCapOut = capOut == null ? 8192 : capOut;
            int effMinOut = minOut == null ? 256 : minOut;
            int effMaxAttempts = maxAttempts == null ? 2 : maxAttempts;
            if (effMaxAttempts < 1 || effMaxAttempts > 5) {
                throw new ProtocolValidationException("invalid_request", "max_attempts must be between 1 and 5");
            }

            UUID id = controlPlane.createRoutingPolicy(
                    caller.tenantId(), name, alias,
                    Boolean.TRUE.equals(allowFallback), effMaxAttempts,
                    Boolean.TRUE.equals(allowClamp), effDefaultOut, effCapOut, effMinOut,
                    effLoopMode, effLoopWin, effLoopThresh, candidateIds);
            controlPlane.recordAdminAudit(actorFor(caller), "create_routing_policy", "routing_policy", id.toString(),
                    Map.of("tenant_id", caller.tenantId().toString(), "alias", alias,
                            "allow_fallback", Boolean.TRUE.equals(allowFallback), "candidates", candidateIds.size()));
            writeJson(response, 201, Map.of(
                    "id", id.toString(),
                    "tenant_id", caller.tenantId().toString(),
                    "alias", alias,
                    "candidates", candidateIds.size()));
        });
    }

    @PostMapping("/api-keys")
    public void createApiKey(@RequestBody(required = false) byte[] body,
                             HttpServletRequest request,
                             HttpServletResponse response) {
        handle(response, () -> {
            AuthenticatedKey caller = requireTenantAdmin(request, true);
            Map<String, Object> json = parseBody(body);
            String name = requireNonBlank(json, "name");
            String rawProj = CanonicalJson.string(json.get("project_id"));
            UUID projectId = (rawProj == null || rawProj.isBlank()) ? null : parseUuid(rawProj, "project_id");
            List<Object> rawScopes = CanonicalJson.list(json.get("scopes"));
            if (rawScopes == null || rawScopes.isEmpty()) {
                throw new ProtocolValidationException("invalid_request", "scopes must be a non-empty array");
            }
            List<String> scopes = new ArrayList<>(rawScopes.size());
            for (Object item : rawScopes) {
                String s = CanonicalJson.string(item);
                if (s == null || s.isBlank()) {
                    throw new ProtocolValidationException("invalid_request", "scopes must contain non-empty strings");
                }
                scopes.add(s);
            }
            Long maxRunLimit = CanonicalJson.strictLong(json.get("max_run_limit_micros"), "max_run_limit_micros");
            Integer maxRunSteps = CanonicalJson.strictInt(json.get("max_run_steps"), "max_run_steps");
            Integer maxRunDeadline = CanonicalJson.strictInt(json.get("max_run_deadline_seconds"), "max_run_deadline_seconds");
            Integer maxActiveRuns = CanonicalJson.strictInt(json.get("max_active_runs"), "max_active_runs");
            Integer expiresInSec = CanonicalJson.strictInt(json.get("expires_in_seconds"), "expires_in_seconds");
            if (expiresInSec != null && expiresInSec <= 0) {
                throw new ProtocolValidationException("invalid_request", "expires_in_seconds must be > 0");
            }
            Instant expiresAt = expiresInSec == null ? null : Instant.now().plusSeconds(expiresInSec);

            MintedApiKey key = controlPlane.createApiKey(
                    caller.tenantId(), projectId, name, scopes, null,
                    maxRunLimit, maxRunSteps, maxRunDeadline, maxActiveRuns, expiresAt);
            controlPlane.recordAdminAudit(actorFor(caller), "create_api_key", "api_key", key.id().toString(),
                    Map.of("tenant_id", caller.tenantId().toString(), "prefix", key.prefix(), "scopes", scopes));
            setNoStoreHeaders(response);
            writeJson(response, 201, Map.of(
                    "id", key.id().toString(),
                    "prefix", key.prefix(),
                    "token", key.rawToken(),
                    "scopes", scopes));
        });
    }

    @GetMapping("/reconcile")
    public void reconcileTenantAccounts(HttpServletRequest request, HttpServletResponse response) {
        handle(response, () -> {
            AuthenticatedKey caller = requireTenantAdmin(request, false);
            List<AccountRebuildResult> results = reconciler.verifyAccountsForTenant(caller.tenantId());
            boolean allMatched = true;
            List<Map<String, Object>> accounts = new ArrayList<>(results.size());
            for (AccountRebuildResult r : results) {
                if (!r.matches()) {
                    allMatched = false;
                }
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("account_id", r.accountId().toString());
                m.put("scope_type", r.scopeType());
                m.put("matches", r.matches());
                m.put("actual_reserved_micros", r.actualReserved());
                m.put("rebuilt_reserved_micros", r.rebuiltReserved());
                m.put("actual_unknown_held_micros", r.actualUnknownHeld());
                m.put("rebuilt_unknown_held_micros", r.rebuiltUnknownHeld());
                m.put("actual_spent_micros", r.actualSpent());
                m.put("rebuilt_spent_micros", r.rebuiltSpent());
                accounts.add(m);
            }
            writeJson(response, 200, Map.of(
                    "tenant_id", caller.tenantId().toString(),
                    "all_matched", allMatched,
                    "accounts_checked", accounts.size(),
                    "accounts", accounts));
        });
    }

    @GetMapping("/audit-logs")
    public void getAuditLogs(@RequestParam(name = "limit", defaultValue = "100") int limit,
                             HttpServletRequest request,
                             HttpServletResponse response) {
        handle(response, () -> {
            if (isValidPlatformOperator(request)) {
                writeJson(response, 200, Map.of(
                        "scope", "platform",
                        "entries", controlPlane.listAdminAuditLogs(null, limit)));
                return;
            }
            AuthenticatedKey caller = requireTenantAdmin(request, false);
            writeJson(response, 200, Map.of(
                    "scope", "tenant",
                    "tenant_id", caller.tenantId().toString(),
                    "entries", controlPlane.listAdminAuditLogs(caller.tenantId(), limit)));
        });
    }

    // -----------------------------------------------------------------------
    // Trust-boundary enforcement
    // -----------------------------------------------------------------------

    private void requirePlatformOperator(HttpServletRequest request) {
        String configured = props.getAdmin().getOperatorToken();
        if (configured == null || configured.isBlank()) {
            throw new LedgerException(new ApiError(
                    403, "operator_disabled",
                    "Platform operator token is not configured on this gateway instance",
                    "auth_error", null, false, null));
        }
        String presented = extractBearerToken(request.getHeader("Authorization"));
        if (presented == null) {
            throw new LedgerException(new ApiError(
                    401, "unauthorized", "Missing Bearer Authorization header",
                    "auth_error", null, false, null));
        }
        if (!constantTimeTokenEquals(configured, presented)) {
            // Distinguish a valid tenant key attempting platform-wide actions (403) vs bad token (401/403).
            if (presented.startsWith("lg_")) {
                throw new LedgerException(new ApiError(
                        403, "forbidden_platform_scope",
                        "Global resource mutations require Platform Operator credentials, not a tenant API key",
                        "auth_error", null, false, null));
            }
            throw new LedgerException(new ApiError(
                    403, "forbidden_platform_scope",
                    "Invalid Platform Operator credentials",
                    "auth_error", null, false, null));
        }
    }

    private boolean isValidPlatformOperator(HttpServletRequest request) {
        String configured = props.getAdmin().getOperatorToken();
        if (configured == null || configured.isBlank()) {
            return false;
        }
        String presented = extractBearerToken(request.getHeader("Authorization"));
        return presented != null && constantTimeTokenEquals(configured, presented);
    }

    private boolean constantTimeTokenEquals(String expected, String actual) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] h1 = md.digest(expected.getBytes(StandardCharsets.UTF_8));
            byte[] h2 = md.digest(actual.getBytes(StandardCharsets.UTF_8));
            return crypto.constantTimeEquals(h1, h2);
        } catch (Exception e) {
            return false;
        }
    }

    private static String extractBearerToken(String header) {
        if (header == null || !header.startsWith("Bearer ")) {
            return null;
        }
        String t = header.substring("Bearer ".length()).trim();
        return t.isEmpty() ? null : t;
    }

    private AuthenticatedKey requireTenantAdmin(HttpServletRequest request, boolean write) {
        AuthenticatedKey caller = authService.authenticate(request.getHeader("Authorization"));
        if (caller.runId() != null) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope", "Run-scoped keys cannot access admin endpoints",
                    "auth_error", null, false, null));
        }
        boolean allowed = write
                ? caller.hasScope("admin:write")
                : (caller.hasScope("admin:write") || caller.hasScope("admin:read"));
        if (!allowed) {
            throw new LedgerException(new ApiError(
                    403, "forbidden_scope",
                    "API key lacks required scope '" + (write ? "admin:write" : "admin:read") + "'",
                    "auth_error", null, false, null));
        }
        return caller;
    }

    private static String actorFor(AuthenticatedKey caller) {
        return "api_key:" + caller.id();
    }

    private static void setNoStoreHeaders(HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-store");
        response.setHeader("Pragma", "no-cache");
    }

    private static Map<String, Object> parseBody(byte[] body) {
        String raw = body == null ? "" : new String(body, StandardCharsets.UTF_8);
        return CanonicalJson.parseObject(raw);
    }

    private static String requireNonBlank(Map<String, Object> json, String field) {
        String val = CanonicalJson.string(json.get(field));
        if (val == null || val.isBlank()) {
            throw new ProtocolValidationException("invalid_request", field + " is required");
        }
        return val;
    }

    private static UUID parseUuid(String raw, String field) {
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException e) {
            throw new ProtocolValidationException("invalid_request", field + " must be a valid UUID");
        }
    }

    private static void handle(HttpServletResponse response, Runnable action) {
        try {
            action.run();
        } catch (LedgerException e) {
            ErrorResponses.write(response, e.apiError());
        } catch (ProtocolValidationException e) {
            ErrorResponses.write(response, ApiError.invalidRequest(e.code(), null, e.getMessage()));
        } catch (DataIntegrityViolationException e) {
            ErrorResponses.write(response, ApiError.invalidRequest(
                    "constraint_violation", null, "Request violated a database integrity constraint"));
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
