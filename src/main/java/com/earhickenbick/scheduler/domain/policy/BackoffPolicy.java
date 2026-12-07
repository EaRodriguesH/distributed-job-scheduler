package com.earhickenbick.scheduler.domain.policy;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class BackoffPolicy {

    private static final double JITTER_FACTOR = 0.15;

    public Duration nextDelay(int attemptNumber, long initialBackoffMs, double multiplier, long maxBackoffMs) {
        return nextDelay(attemptNumber, initialBackoffMs, multiplier, maxBackoffMs, true);
    }

    public Duration nextDelay(
            int attemptNumber,
            long initialBackoffMs,
            double multiplier,
            long maxBackoffMs,
            boolean applyJitter
    ) {
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1");
        }
        if (initialBackoffMs <= 0) {
            throw new IllegalArgumentException("initialBackoffMs must be > 0");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        if (maxBackoffMs < initialBackoffMs) {
            throw new IllegalArgumentException("maxBackoffMs must be >= initialBackoffMs");
        }

        double raw = initialBackoffMs * Math.pow(multiplier, attemptNumber - 1);
        long capped = (long) Math.min(raw, maxBackoffMs);
        if (!applyJitter || capped <= 10) {
            return Duration.ofMillis(capped);
        }

        double jitterRange = capped * JITTER_FACTOR;
        long offset = (long) ThreadLocalRandom.current().nextDouble(-jitterRange, jitterRange);
        long withJitter = Math.max(1L, Math.min(maxBackoffMs, capped + offset));
        return Duration.ofMillis(withJitter);
    }
}
