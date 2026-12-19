package com.runledger.ledger;

import com.runledger.controlplane.ControlPlaneService;
import com.runledger.controlplane.ControlPlaneService.MintedApiKey;
import com.runledger.ledger.LedgerReconciler.AccountRebuildResult;
import com.runledger.ledger.LedgerService.AdmissionCommand;
import com.runledger.ledger.LedgerService.AdmittedAttempt;
import com.runledger.ledger.LedgerService.SettlementResult;
import com.runledger.protocol.CanonicalUsage;
import com.runledger.protocol.TerminalMode;
import com.runledger.run.RunService;
import com.runledger.run.RunService.CreateRunRequest;
import com.runledger.run.RunService.CreatedRun;
import com.runledger.security.AuthService;
import com.runledger.security.AuthService.AuthenticatedKey;
import com.runledger.security.CryptoService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * M2 Ledger invariants & concurrency integration tests against real PostgreSQL 16:
 * C1 (budget cliff & 3-tier parity), ADR-0002 (untracked bypass + epoch rotation),
 * C1b (output limits & opt-in clamp), C2-ledger (overshoot, unknown_hold, concurrent resolve_unknown).
 */
@SpringBootTest
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class LedgerConcurrencyAndInvariantsIntegrationTest {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("runledger")
            .withUsername("runledger")
            .withPassword("runledger");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired ControlPlaneService controlPlane;
    @Autowired AuthService authService;
    @Autowired RunService runService;
    @Autowired LedgerService ledgerService;
    @Autowired LedgerReconciler reconciler;
    @Autowired CryptoService crypto;
    @Autowired JdbcClient jdbc;

    @Test
    void c1ConcurrentBudgetCliffEnforcesThreeTierHardCapAndExactRebuild() throws Exception {
        // Price: $10/M input, $100/M output. inBound=10_000 (100_000 micros) + out=5_000 (500_000 micros) = 600_000 micros ($0.60)
        Fixture f = createFixture("c1-cliff", 10_000_000L, 8_000_000L, false, 2048, 8192, 256,
                10_000_000L, 100_000_000L);
        CreatedRun run = runService.createRun(f.caller(), new CreateRunRequest(
                "cliff-agent", f.alias(), 5_000_000L, "USD", 100, 600, null,
                true, null, null, null, false, Map.of()));

        int concurrency = 50;
        CountDownLatch startGate = new CountDownLatch(1);
        List<AdmittedAttempt> admitted = java.util.Collections.synchronizedList(new ArrayList<>());
        AtomicInteger rejected402 = new AtomicInteger();

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < concurrency; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    try {
                        startGate.await();
                        Optional<AdmittedAttempt> res = ledgerService.admitNewStep(new AdmissionCommand(
                                run.runId(), "step-" + idx, crypto.requestHmac("body-" + idx),
                                f.alias(), 10_000, 5_000, null));
                        res.ifPresent(admitted::add);
                    } catch (LedgerException e) {
                        assertThat(e.apiError().httpStatus()).isEqualTo(402);
                        assertThat(e.apiError().code()).isEqualTo("run_budget_exceeded");
                        assertThat(e.apiError().shouldRetry()).isFalse();
                        rejected402.incrementAndGet();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            startGate.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        }

        // $5.00 / $0.60 = max 8 concurrent admissions
        assertThat(admitted).hasSize(8);
        assertThat(rejected402.get()).isEqualTo(concurrency - 8);

        // Verify per-account rebuild & invariant I1 while all 8 are reserved
        for (UUID accountId : List.of(run.tenantAccountId(), run.projectAccountId(), run.runAccountId())) {
            AccountRebuildResult r = reconciler.verifyAccount(accountId);
            assertThat(r.matches()).as("account %s", accountId).isTrue();
            assertThat(r.actualReserved()).isEqualTo(8L * 600_000L);
            assertThat(r.actualSpent()).isEqualTo(0L);
        }

        // Settle all 8 with much smaller actual usage (1000 in + 100 out = 10_000 + 10_000 = 20_000 micros each)
        for (AdmittedAttempt att : admitted) {
            ledgerService.markDispatching(att.attemptId());
            SettlementResult sr = ledgerService.settleSuccess(
                    run.runId(), att.stepId(), att.attemptId(),
                    new CanonicalUsage(1_000L, 100L, 1_100L, null, null), null, List.of());
            assertThat(sr.applied()).isTrue();
            assertThat(sr.costMicros()).isEqualTo(20_000L);
        }

        // After settling 8 * 20_000 = 160_000 micros, headroom is restored and a 9th step succeeds!
        Optional<AdmittedAttempt> ninth = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "step-after-settle", crypto.requestHmac("body-after"),
                f.alias(), 10_000, 5_000, null));
        assertThat(ninth).isPresent();
        ledgerService.settleSuccess(run.runId(), ninth.get().stepId(), ninth.get().attemptId(),
                new CanonicalUsage(1_000L, 100L, 1_100L, null, null), null, List.of());

        for (UUID accountId : List.of(run.tenantAccountId(), run.projectAccountId(), run.runAccountId())) {
            AccountRebuildResult r = reconciler.verifyAccount(accountId);
            assertThat(r.matches()).isTrue();
            assertThat(r.actualReserved()).isEqualTo(0L);
            assertThat(r.actualSpent()).isEqualTo(9L * 20_000L);
        }
        assertThat(reconciler.verifyAttemptParityForRun(run.runId())).isEmpty();
    }

    @Test
    void adr0002UntrackedAccountsSkipLedgerAndEpochRotationIsolatesOldRuns() {
        // Tenant and Project start untracked (limit_micros = NULL)
        Fixture f = createFixture("adr2-epoch", null, null, false, 2048, 8192, 256,
                10_000_000L, 100_000_000L);
        CreatedRun runA = runService.createRun(f.caller(), new CreateRunRequest(
                "agent-a", f.alias(), 2_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));
        assertThat(runA.tenantAccountId()).isNull();
        assertThat(runA.projectAccountId()).isNull();

        AdmittedAttempt attA = ledgerService.admitNewStep(new AdmissionCommand(
                runA.runId(), "a-1", crypto.requestHmac("a-1"), f.alias(), 10_000, 1_000, null)).orElseThrow();
        ledgerService.settleSuccess(runA.runId(), attA.stepId(), attA.attemptId(),
                new CanonicalUsage(1_000L, 100L, 1_100L, null, null), null, List.of());

        // Zero ledger rows on the untracked tenant/project accounts
        Integer untrackedEntries = jdbc.sql("""
                SELECT COUNT(*) FROM ledger_entries WHERE account_id IN (:tAcc, :pAcc)
                """)
                .param("tAcc", f.tenantAccountId())
                .param("pAcc", f.projectAccountId())
                .query(Integer.class)
                .single();
        assertThat(untrackedEntries).isZero();

        // Rotate Tenant to a tracked $0.50 epoch -> Run B binds it, Run A remains unbound!
        UUID trackedTenantEpoch = controlPlane.rotateAccountEpoch("tenant", f.tenantId(), "USD", 500_000L);
        CreatedRun runB = runService.createRun(f.caller(), new CreateRunRequest(
                "agent-b", f.alias(), 2_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));
        assertThat(runB.tenantAccountId()).isEqualTo(trackedTenantEpoch);

        // Run B reserving 600_000 fails on Tenant cap (500_000), while Run A still succeeds!
        assertThatThrownBy(() -> ledgerService.admitNewStep(new AdmissionCommand(
                runB.runId(), "b-1", crypto.requestHmac("b-1"), f.alias(), 10_000, 5_000, null)))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> assertThat(((LedgerException) ex).apiError().code()).isEqualTo("tenant_budget_exceeded"));

        Optional<AdmittedAttempt> runA2 = ledgerService.admitNewStep(new AdmissionCommand(
                runA.runId(), "a-2", crypto.requestHmac("a-2"), f.alias(), 10_000, 5_000, null));
        assertThat(runA2).isPresent();
    }

    @Test
    void c1bOutputLimitsAndOptInClampBehavior() {
        // Input 10_000 * $3.75/M = 37_500 micros; output $15/M = 15 micros/token.
        // Default max output 2048 -> output reserve 30_720 -> total 68_220.
        Fixture noClamp = createFixture("c1b-noclamp", null, null, false, 2048, 8192, 256,
                3_750_000L, 15_000_000L);
        CreatedRun run1 = runService.createRun(noClamp.caller(), new CreateRunRequest(
                "a", noClamp.alias(), 52_500L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        // Client > policy cap (8192) -> 400
        assertThatThrownBy(() -> ledgerService.admitNewStep(new AdmissionCommand(
                run1.runId(), "over-cap", crypto.requestHmac("x"), noClamp.alias(), 10_000, 10_000, null)))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> {
                    assertThat(((LedgerException) ex).apiError().httpStatus()).isEqualTo(400);
                    assertThat(((LedgerException) ex).apiError().code()).isEqualTo("max_output_tokens_exceeds_policy");
                });

        // Clamp disabled -> headroom 52_500 < 68_220 -> 402
        assertThatThrownBy(() -> ledgerService.admitNewStep(new AdmissionCommand(
                run1.runId(), "no-clamp", crypto.requestHmac("y"), noClamp.alias(), 10_000, null, null)))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> assertThat(((LedgerException) ex).apiError().httpStatus()).isEqualTo(402));

        // Clamp enabled -> headroom 52_500 clamps default 2048 down to exactly 1000 tokens!
        Fixture withClamp = createFixture("c1b-clamp", null, null, true, 2048, 8192, 256,
                3_750_000L, 15_000_000L);
        CreatedRun run2 = runService.createRun(withClamp.caller(), new CreateRunRequest(
                "b", withClamp.alias(), 52_500L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));
        AdmittedAttempt clamped = ledgerService.admitNewStep(new AdmissionCommand(
                run2.runId(), "clamped", crypto.requestHmac("z"), withClamp.alias(), 10_000, null, null))
                .orElseThrow();
        assertThat(clamped.outputClamped()).isTrue();
        assertThat(clamped.requestedMaxOutputTokens()).isEqualTo(2048);
        assertThat(clamped.effectiveMaxOutputTokens()).isEqualTo(1000);
        assertThat(clamped.reserve().totalReserveMicros()).isEqualTo(52_500L);

        // Headroom below min_output_tokens (256 -> needs 37_500 + 3_840 = 41_340) -> 402
        CreatedRun run3 = runService.createRun(withClamp.caller(), new CreateRunRequest(
                "c", withClamp.alias(), 40_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));
        assertThatThrownBy(() -> ledgerService.admitNewStep(new AdmissionCommand(
                run3.runId(), "too-small", crypto.requestHmac("w"), withClamp.alias(), 10_000, null, null)))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> assertThat(((LedgerException) ex).apiError().httpStatus()).isEqualTo(402));
    }

    @Test
    void c2OvershootAndConcurrentResolveUnknownAreIdempotentAndReconcileCleanly() throws Exception {
        Fixture f = createFixture("c2-unknown", 5_000_000L, 5_000_000L, false, 2048, 8192, 256,
                10_000_000L, 100_000_000L);
        CreatedRun run = runService.createRun(f.caller(), new CreateRunRequest(
                "agent-u", f.alias(), 500_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        // Step 1: unknown_hold -> 30 concurrent resolve_unknown -> exactly 1 applies; late settle is no-op.
        AdmittedAttempt att1 = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "u-1", crypto.requestHmac("u-1"), f.alias(), 10_000, 1_000, null)).orElseThrow();
        assertThat(att1.reserve().totalReserveMicros()).isEqualTo(200_000L);

        ledgerService.markDispatching(att1.attemptId());
        assertThat(ledgerService.markUnknownHold(
                run.runId(), att1.stepId(), att1.attemptId(), Instant.now(), "crash_mid_dispatch", true)).isTrue();

        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger wins = new AtomicInteger();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                futures.add(pool.submit(() -> {
                    try {
                        gate.await();
                        if (ledgerService.resolveUnknown(run.runId(), att1.stepId(), att1.attemptId())) {
                            wins.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            gate.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        }
        assertThat(wins.get()).isEqualTo(1);

        // Late normal settlement must be rejected (no-op)
        SettlementResult late = ledgerService.settleSuccess(
                run.runId(), att1.stepId(), att1.attemptId(),
                new CanonicalUsage(500L, 100L, 600L, null, null), null, List.of());
        assertThat(late.applied()).isFalse();

        // Step 2: overshoot (actual 400_000 > reserved 200_000 -> total spent 600_000 > limit 500_000!)
        AdmittedAttempt att2 = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "u-2", crypto.requestHmac("u-2"), f.alias(), 10_000, 1_000, null)).orElseThrow();
        SettlementResult overshoot = ledgerService.settleSuccess(
                run.runId(), att2.stepId(), att2.attemptId(),
                new CanonicalUsage(10_000L, 3_000L, 13_000L, null, null), null, List.of());
        assertThat(overshoot.applied()).isTrue();
        assertThat(overshoot.costMicros()).isEqualTo(400_000L);
        assertThat(overshoot.overshootMicros()).isEqualTo(200_000L);

        // Subsequent admission must fail with 402 because spent (600_000) > limit (500_000)
        assertThatThrownBy(() -> ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "u-3", crypto.requestHmac("u-3"), f.alias(), 1_000, 100, null)))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> assertThat(((LedgerException) ex).apiError().httpStatus()).isEqualTo(402));

        // Exact per-account rebuild & 3-tier parity!
        for (UUID accountId : List.of(run.tenantAccountId(), run.projectAccountId(), run.runAccountId())) {
            AccountRebuildResult r = reconciler.verifyAccount(accountId);
            assertThat(r.matches()).isTrue();
            assertThat(r.actualReserved()).isEqualTo(0L);
            assertThat(r.actualUnknownHeld()).isEqualTo(0L);
            assertThat(r.actualSpent()).isEqualTo(600_000L);
        }
        assertThat(reconciler.verifyAttemptParityForRun(run.runId())).isEmpty();
    }

    @Test
    void p1MaxActiveRunsIsStrictlyEnforcedUnderConcurrency() throws Exception {
        UUID tenantId = controlPlane.createTenant("maxactive-t-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, "maxactive-p");
        UUID providerId = controlPlane.createProvider("maxactive-prov-" + UUID.randomUUID(),
                "http://127.0.0.1:9999/v1", "sk-test", 30_000);
        UUID pbId = controlPlane.createPriceBook("maxactive-pb-" + UUID.randomUUID(), 1, "USD",
                10_000_000L, 100_000_000L, 1_000_000L, 10_000_000L);
        UUID routeId = controlPlane.createRoute(providerId, "maxactive-route", "mock-model",
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "mock:domain");
        String alias = "maxactive-alias";
        controlPlane.createRoutingPolicy(tenantId, "maxactive-pol", alias, false, 2,
                false, 2048, 8192, 256, "off", 8, 3, List.of(routeId));
        MintedApiKey key = controlPlane.createApiKey(tenantId, projectId, "limited-orch",
                List.of("runs:create", "runs:read"),
                null, null, null, null, 2 /* maxActiveRuns */, null);
        AuthenticatedKey caller = authService.authenticate("Bearer " + key.rawToken());

        int attempts = 20;
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger created = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < attempts; i++) {
                futures.add(pool.submit(() -> {
                    try {
                        gate.await();
                        runService.createRun(caller, new CreateRunRequest(
                                "agent", alias, 100_000L, "USD", 5, 60, null,
                                false, null, null, null, false, Map.of()));
                        created.incrementAndGet();
                    } catch (LedgerException e) {
                        assertThat(e.apiError().httpStatus()).isEqualTo(409);
                        assertThat(e.apiError().code()).isEqualTo("max_active_runs_exceeded");
                        rejected.incrementAndGet();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            gate.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(created.get()).isEqualTo(2);
        assertThat(rejected.get()).isEqualTo(attempts - 2);
    }

    @Test
    void p2ClaimRetryRejectsOversizedInputTokensAndPriorAmbiguousAttempts() {
        Fixture f = createFixture("retry-guards", null, null, false, 2048, 8192, 256,
                10_000_000L, 100_000_000L);
        CreatedRun run = runService.createRun(f.caller(), new CreateRunRequest(
                "agent", f.alias(), 5_000_000L, "USD", 10, 600, null,
                false, null, null, null, false, Map.of()));

        AdmittedAttempt att = ledgerService.admitNewStep(new AdmissionCommand(
                run.runId(), "r-1", crypto.requestHmac("r-1"), f.alias(), 100, 100, null)).orElseThrow();
        assertThat(ledgerService.markDispatching(att.attemptId())).isTrue();
        assertThat(ledgerService.settlePreCommitRelease(
                run.runId(), att.stepId(), att.attemptId(), true, "upstream_429", 429)).isTrue();

        // Exceeding route maxInputTokens (128_000) during retry claim -> 422
        assertThatThrownBy(() -> ledgerService.claimRetryAttempt(
                run.runId(), att.stepId(), f.alias(), 200_000, 100))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> {
                    assertThat(((LedgerException) ex).apiError().httpStatus()).isEqualTo(422);
                    assertThat(((LedgerException) ex).apiError().code()).isEqualTo("max_input_tokens_exceeded");
                });

        // Also verify prior ambiguous (unknown_hold) attempt blocks retry claim even if step state were retryable_failed
        AdmittedAttempt att2 = ledgerService.claimRetryAttempt(
                run.runId(), att.stepId(), f.alias(), 100, 100);
        assertThat(ledgerService.markDispatching(att2.attemptId())).isTrue();
        assertThat(ledgerService.markUnknownHold(
                run.runId(), att2.stepId(), att2.attemptId(), Instant.now().plusSeconds(60), "ambiguous", false))
                .isTrue();
        jdbc.sql("UPDATE steps SET state = 'retryable_failed', completed_at = NULL WHERE id = :id")
                .param("id", att.stepId())
                .update();

        assertThatThrownBy(() -> ledgerService.claimRetryAttempt(
                run.runId(), att.stepId(), f.alias(), 100, 100))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> {
                    assertThat(((LedgerException) ex).apiError().httpStatus()).isEqualTo(409);
                    assertThat(((LedgerException) ex).apiError().code()).isEqualTo("step_terminal_no_retry");
                });
    }

    private Fixture createFixture(
            String prefix,
            Long tenantLimit,
            Long projectLimit,
            boolean allowClamp,
            int defaultOut,
            int maxOutCap,
            int minOut,
            long inRate,
            long outRate) {
        UUID tenantId = controlPlane.createTenant(prefix + "-tenant-" + UUID.randomUUID());
        UUID projectId = controlPlane.createProject(tenantId, prefix + "-project");
        UUID tenantAcc = controlPlane.rotateAccountEpoch("tenant", tenantId, "USD", tenantLimit);
        UUID projectAcc = controlPlane.rotateAccountEpoch("project", projectId, "USD", projectLimit);
        UUID providerId = controlPlane.createProvider(prefix + "-prov-" + UUID.randomUUID(),
                "http://127.0.0.1:9999/v1", "sk-test", 30_000);
        UUID pbId = controlPlane.createPriceBook(prefix + "-pb-" + UUID.randomUUID(), 1, "USD",
                inRate, outRate, inRate / 10, inRate);
        UUID routeId = controlPlane.createRoute(providerId, prefix + "-route", "mock-model",
                TerminalMode.REQUIRE_DONE, 128_000, 16_384, 128_000, pbId, "mock:domain");
        String alias = prefix + "-alias";
        controlPlane.createRoutingPolicy(tenantId, prefix + "-policy", alias, false, 3,
                allowClamp, defaultOut, maxOutCap, minOut, "warn", 8, 3, List.of(routeId));
        MintedApiKey key = controlPlane.createApiKey(tenantId, projectId, prefix + "-orch",
                List.of("runs:create", "chat:invoke", "runs:read", "runs:cancel"),
                null, null, null, null, null, null);
        AuthenticatedKey caller = authService.authenticate("Bearer " + key.rawToken());
        return new Fixture(tenantId, projectId, tenantAcc, projectAcc, alias, caller);
    }

    private record Fixture(
            UUID tenantId,
            UUID projectId,
            UUID tenantAccountId,
            UUID projectAccountId,
            String alias,
            AuthenticatedKey caller) {
    }
}
