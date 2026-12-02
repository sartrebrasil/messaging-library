package com.example.messaging.spi;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpiryTimerTest {

    @Test
    void runsTheActionOnceAfterTheDeadline() throws InterruptedException {
        var ran = new CountDownLatch(1);
        var runs = new AtomicInteger();
        Instant at = Instant.now().plusMillis(150);
        try (var timer = new ExpiryTimer("test-expiry-")) {
            timer.schedule(at, () -> {
                assertFalse(Instant.now().isBefore(at), "rodou antes do prazo");
                runs.incrementAndGet();
                ran.countDown();
            });

            assertTrue(ran.await(2, TimeUnit.SECONDS));
            Thread.sleep(Duration.ofMillis(200));
            assertEquals(1, runs.get());
        }
    }

    @Test
    void aDeadlineInThePastRunsRightAway() throws InterruptedException {
        var ran = new CountDownLatch(1);
        try (var timer = new ExpiryTimer("test-expiry-")) {
            timer.schedule(Instant.now().minusSeconds(5), ran::countDown);

            assertTrue(ran.await(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void nothingRunsAfterClose() throws InterruptedException {
        var runs = new AtomicInteger();
        var timer = new ExpiryTimer("test-expiry-");
        timer.close();

        assertDoesNotThrow(() -> timer.schedule(Instant.now(), runs::incrementAndGet));
        Thread.sleep(Duration.ofMillis(200));
        assertEquals(0, runs.get());
    }
}
