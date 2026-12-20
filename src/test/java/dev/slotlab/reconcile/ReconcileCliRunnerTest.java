package dev.slotlab.reconcile;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.support.MutableTimeProvider;
import org.junit.jupiter.api.Test;
import org.springframework.boot.DefaultApplicationArguments;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ReconcileCliRunnerTest {

    private static BookingReconciler stubReconciler(Instant expectedCutoff, BookingReconciler.ReconcileReport report) {
        return new BookingReconciler(null) {
            @Override
            public ReconcileReport reconcile(Instant now) {
                assertThat(now).isEqualTo(expectedCutoff);
                return report;
            }
        };
    }

    @Test
    void printsCleanJsonAndExitsZeroWhenReconcilerIsClean() throws Exception {
        Instant cutoff = Instant.parse("2027-01-06T01:05:00Z");
        BookingReconciler reconciler = stubReconciler(cutoff, new BookingReconciler.ReconcileReport(
                12L, List.of(), List.of(), List.of(), List.of(), 0L, 0L, null
        ));

        ReconcileCliRunner runner = new ReconcileCliRunner(
                reconciler, new MutableTimeProvider(), new ObjectMapper(), cutoff.toString()
        );

        String output = captureStdout(() -> runner.run(new DefaultApplicationArguments()));
        assertThat(runner.getExitCode()).isZero();
        JsonNode json = new ObjectMapper().readTree(output.trim());
        assertThat(json.get("clean").asBoolean()).isTrue();
        assertThat(json.get("totalReservations").asLong()).isEqualTo(12L);
        assertThat(json.get("cutoffUtc").asText()).isEqualTo(cutoff.toString());
    }

    @Test
    void exitsTwoWhenReconcilerReportsAnomalies() throws Exception {
        MutableTimeProvider clock = new MutableTimeProvider();
        BookingReconciler reconciler = stubReconciler(clock.now(), new BookingReconciler.ReconcileReport(
                5L,
                List.of(),
                List.of(new BookingReconciler.QuotaViolation(101L, LocalDate.of(2027, 1, 6), 9)),
                List.of(),
                List.of(),
                0L,
                0L,
                null
        ));

        ReconcileCliRunner runner = new ReconcileCliRunner(reconciler, clock, new ObjectMapper(), "");
        String output = captureStdout(() -> runner.run(new DefaultApplicationArguments()));
        assertThat(runner.getExitCode()).isEqualTo(2);
        JsonNode json = new ObjectMapper().readTree(output.trim());
        assertThat(json.get("clean").asBoolean()).isFalse();
        assertThat(json.get("quotaViolationCount").asInt()).isEqualTo(1);
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static String captureStdout(ThrowingRunnable action) throws Exception {
        PrintStream orig = System.out;
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(baos, true, StandardCharsets.UTF_8)) {
            System.setOut(ps);
            action.run();
        } finally {
            System.setOut(orig);
        }
        return baos.toString(StandardCharsets.UTF_8);
    }
}
