package com.runledger.observability;

import com.runledger.capture.CaptureService;
import com.runledger.runtime.InFlightAttemptRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Low-cardinality Micrometer / Prometheus metrics for RunLedger data plane, ledger,
 * failover, Loop Guard, detached streams, and background Sweeper (M4).
 *
 * <p>Never places unbounded IDs (run_id, step_id, api_key) in metric tags.</p>
 */
@Component
public class RunLedgerMetrics {

    private final MeterRegistry registry;
    private final Timer admissionTimer;
    private final Timer ttftTimer;
    private final Timer streamRequestTimer;
    private final Timer nonStreamRequestTimer;
    private final Counter overshootCount;
    private final Counter overshootMicros;

    public RunLedgerMetrics(
            MeterRegistry registry,
            InFlightAttemptRegistry inFlightRegistry,
            CaptureService captureService) {
        this.registry = registry;
        this.admissionTimer = Timer.builder("runledger.admission.duration")
                .description("PostgreSQL single-TX Step admission latency")
                .register(registry);
        this.ttftTimer = Timer.builder("runledger.ttft.duration")
                .description("Time from upstream dispatch to first semantic delta")
                .register(registry);
        this.streamRequestTimer = Timer.builder("runledger.request.duration")
                .description("End-to-end governed chat completion latency")
                .tag("stream", "true")
                .register(registry);
        this.nonStreamRequestTimer = Timer.builder("runledger.request.duration")
                .description("End-to-end governed chat completion latency")
                .tag("stream", "false")
                .register(registry);
        this.overshootCount = Counter.builder("runledger.budget.overshoot.total")
                .description("Count of settlements where actual cost exceeded conservative reserve")
                .register(registry);
        this.overshootMicros = Counter.builder("runledger.budget.overshoot.micros.total")
                .description("Cumulative overshoot micros across settlements")
                .register(registry);

        Gauge.builder("runledger.inflight.attempts", inFlightRegistry, InFlightAttemptRegistry::activeAttemptCount)
                .description("Active in-flight upstream Attempts on this replica")
                .register(registry);
        Gauge.builder("runledger.capture.memory.bytes", captureService, CaptureService::inMemoryReservedBytes)
                .description("In-memory capture buffer bytes currently reserved on this replica")
                .register(registry);
        Gauge.builder("runledger.capture.skipped.total", captureService, CaptureService::skippedCount)
                .description("Best-effort capture writes skipped due to size or memory bounds")
                .register(registry);
    }

    public void recordAdmission(boolean admitted, String code, long durationNanos) {
        admissionTimer.record(durationNanos, TimeUnit.NANOSECONDS);
        Counter.builder("runledger.admissions.total")
                .description("Step admission outcomes")
                .tag("outcome", admitted ? "admitted" : "rejected")
                .tag("code", code == null ? "ok" : code)
                .register(registry)
                .increment();
    }

    public void recordSettlement(String reason) {
        Counter.builder("runledger.settlements.total")
                .description("Attempt settlement transitions")
                .tag("reason", reason)
                .register(registry)
                .increment();
    }

    public void recordOvershoot(long deltaMicros) {
        if (deltaMicros > 0) {
            overshootCount.increment();
            overshootMicros.increment(deltaMicros);
        }
    }

    public void recordFailover(boolean admitted) {
        Counter.builder("runledger.failover.total")
                .description("Pre-commit failover transitions")
                .tag("outcome", admitted ? "admitted" : "denied")
                .register(registry)
                .increment();
    }

    public void recordPinEvent(String type) {
        Counter.builder("runledger.pin.events.total")
                .description("Run route pin lifecycle events")
                .tag("type", type)
                .register(registry)
                .increment();
    }

    public void recordLoopGuard(String action) {
        Counter.builder("runledger.loop.guard.total")
                .description("FR-18 Loop Guard heuristic signals")
                .tag("action", action)
                .register(registry)
                .increment();
    }

    public void recordIdempotency(String outcome) {
        Counter.builder("runledger.idempotency.total")
                .description("Idempotency fast-path outcomes")
                .tag("outcome", outcome)
                .register(registry)
                .increment();
    }

    public void recordDetachedStream(boolean continued) {
        Counter.builder("runledger.detached.streams.total")
                .description("Client disconnect detached stream decisions")
                .tag("outcome", continued ? "continued" : "rejected")
                .register(registry)
                .increment();
    }

    public void recordCancellation(String source) {
        Counter.builder("runledger.cancellations.total")
                .description("Run cancellation triggers and propagation")
                .tag("source", source)
                .register(registry)
                .increment();
    }

    public void recordSweeperItems(String kind, int count) {
        if (count > 0) {
            Counter.builder("runledger.sweeper.items.total")
                    .description("Items recovered or cleaned by RecoverySweeper")
                    .tag("kind", kind)
                    .register(registry)
                    .increment(count);
        }
    }

    public void recordTtft(long nanos) {
        if (nanos >= 0) {
            ttftTimer.record(nanos, TimeUnit.NANOSECONDS);
        }
    }

    public void recordRequestDuration(boolean stream, long nanos) {
        if (nanos >= 0) {
            (stream ? streamRequestTimer : nonStreamRequestTimer).record(nanos, TimeUnit.NANOSECONDS);
        }
    }
}
