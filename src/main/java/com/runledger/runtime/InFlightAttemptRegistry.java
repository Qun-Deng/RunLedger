package com.runledger.runtime;

import okhttp3.Call;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tracks all active in-flight Attempts on this gateway replica so Run cancellation
 * ({@code LISTEN/NOTIFY} or 1s fallback poll) and graceful shutdown can cancel upstream
 * {@link Call}s immediately (ADR-0011, C7).
 */
@Component
public class InFlightAttemptRegistry {

    private final Map<UUID, Set<AttemptHandle>> byRun = new ConcurrentHashMap<>();

    public AttemptHandle register(UUID runId, UUID attemptId, Call call, AtomicReference<String> cancelReason) {
        AttemptHandle handle = new AttemptHandle(runId, attemptId, call, cancelReason);
        byRun.compute(runId, (id, set) -> {
            Set<AttemptHandle> target = set == null ? ConcurrentHashMap.newKeySet() : set;
            target.add(handle);
            return target;
        });
        return handle;
    }

    public void unregister(AttemptHandle handle) {
        if (handle == null) {
            return;
        }
        byRun.computeIfPresent(handle.runId(), (id, set) -> {
            set.remove(handle);
            return set.isEmpty() ? null : set;
        });
    }

    public int cancelRunLocally(UUID runId, String reason) {
        Set<AttemptHandle> handles = byRun.get(runId);
        if (handles == null || handles.isEmpty()) {
            return 0;
        }
        int cancelled = 0;
        for (AttemptHandle handle : List.copyOf(handles)) {
            handle.cancel(reason);
            cancelled++;
        }
        return cancelled;
    }

    public List<UUID> activeRunIds() {
        return new ArrayList<>(byRun.keySet());
    }

    public int activeAttemptCount() {
        int sum = 0;
        for (Set<AttemptHandle> set : byRun.values()) {
            sum += set.size();
        }
        return sum;
    }

    public static final class AttemptHandle {
        private final UUID runId;
        private final UUID attemptId;
        private final Call call;
        private final AtomicReference<String> cancelReason;

        AttemptHandle(UUID runId, UUID attemptId, Call call, AtomicReference<String> cancelReason) {
            this.runId = runId;
            this.attemptId = attemptId;
            this.call = call;
            this.cancelReason = cancelReason;
        }

        public UUID runId() {
            return runId;
        }

        public UUID attemptId() {
            return attemptId;
        }

        public void cancel(String reason) {
            cancelReason.compareAndSet(null, reason);
            call.cancel();
        }
    }
}
