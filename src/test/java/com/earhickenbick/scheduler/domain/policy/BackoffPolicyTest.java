package com.earhickenbick.scheduler.domain.policy;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BackoffPolicyTest {

    private final BackoffPolicy policy = new BackoffPolicy();

    @Test
    void computesExponentialBackoffWithoutJitter() {
        assertThat(policy.nextDelay(1, 1000, 2.0, 10_000, false)).isEqualTo(Duration.ofMillis(1000));
        assertThat(policy.nextDelay(2, 1000, 2.0, 10_000, false)).isEqualTo(Duration.ofMillis(2000));
        assertThat(policy.nextDelay(3, 1000, 2.0, 10_000, false)).isEqualTo(Duration.ofMillis(4000));
        assertThat(policy.nextDelay(4, 1000, 2.0, 10_000, false)).isEqualTo(Duration.ofMillis(8000));
        assertThat(policy.nextDelay(5, 1000, 2.0, 10_000, false)).isEqualTo(Duration.ofMillis(10_000));
    }

    @Test
    void appliesBoundedJitterWithinFifteenPercent() {
        for (int i = 0; i < 50; i++) {
            Duration delay = policy.nextDelay(2, 1000, 2.0, 10_000, true);
            assertThat(delay.toMillis()).isBetween(1700L, 2300L);
        }
    }

    @Test
    void rejectsInvalidParameters() {
        assertThatThrownBy(() -> policy.nextDelay(0, 1000, 2.0, 5000, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> policy.nextDelay(1, 0, 2.0, 5000, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> policy.nextDelay(1, 1000, 0.5, 5000, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> policy.nextDelay(1, 5000, 2.0, 1000, false))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
