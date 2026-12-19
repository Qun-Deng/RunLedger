package com.runledger.routing;

import com.runledger.config.RunLedgerProperties;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-replica passive health & circuit breaker per Route (ADR-0006 §8).
 *
 * <p>No active synthetic probes are ever sent. Consecutive retryable/ambiguous/post-commit
 * failures open the circuit for {@code cooldownSeconds}; after cooldown, a single half-open
 * probe is admitted by CAS-advancing {@code openUntil} so a probe that fails admission before
 * dispatch can never permanently wedge the circuit.</p>
 */
@Component
public class RouteHealthTracker {

    private final RunLedgerProperties props;
    private final Map<UUID, RouteState> states = new ConcurrentHashMap<>();

    public RouteHealthTracker(RunLedgerProperties props) {
        this.props = props;
    }

    /** Read-only check: returns true if the route circuit is currently open (before cooldown). */
    public boolean isCircuitOpen(UUID routeId) {
        RouteState state = states.get(routeId);
        if (state == null) {
            return false;
        }
        Instant openUntil = state.openUntil.get();
        return openUntil != null && Instant.now().isBefore(openUntil);
    }

    /**
     * Returns true if the route can accept a request now (closed, or single half-open probe
     * after cooldown elapsed).
     */
    public boolean isAvailable(UUID routeId) {
        RouteState state = states.get(routeId);
        if (state == null) {
            return true;
        }
        Instant openUntil = state.openUntil.get();
        if (openUntil == null) {
            return true;
        }
        Instant now = Instant.now();
        if (now.isBefore(openUntil)) {
            return false;
        }
        // Cooldown elapsed: admit a single half-open probe by CAS-extending openUntil.
        // If this caller never dispatches (e.g., rejected on budget), the window naturally expires.
        Instant nextWindow = now.plusSeconds(Math.max(1L, props.getCircuitBreaker().getCooldownSeconds()));
        return state.openUntil.compareAndSet(openUntil, nextWindow);
    }

    public void recordSuccess(UUID routeId) {
        RouteState state = states.computeIfAbsent(routeId, ignored -> new RouteState());
        state.consecutiveFailures.set(0);
        state.openUntil.set(null);
    }

    public void recordFailure(UUID routeId) {
        RouteState state = states.computeIfAbsent(routeId, ignored -> new RouteState());
        int failures = state.consecutiveFailures.incrementAndGet();
        if (failures >= props.getCircuitBreaker().getFailureThreshold()) {
            state.openUntil.set(Instant.now().plusSeconds(Math.max(1L, props.getCircuitBreaker().getCooldownSeconds())));
        }
    }

    /** Explicitly trips a route open (useful in tests / admin emergency drain). */
    public void tripOpen(UUID routeId) {
        RouteState state = states.computeIfAbsent(routeId, ignored -> new RouteState());
        state.consecutiveFailures.set(props.getCircuitBreaker().getFailureThreshold());
        state.openUntil.set(Instant.now().plusSeconds(Math.max(1L, props.getCircuitBreaker().getCooldownSeconds())));
    }

    public void resetAll() {
        states.clear();
    }

    private static final class RouteState {
        final AtomicInteger consecutiveFailures = new AtomicInteger();
        final AtomicReference<Instant> openUntil = new AtomicReference<>();
    }
}
