package dev.slotlab.reconcile;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.slotlab.common.time.TimeProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
@ConditionalOnProperty(name = "slotlab.reconcile.run-once", havingValue = "true")
public class ReconcileCliRunner implements ApplicationRunner, ExitCodeGenerator {

    private final BookingReconciler reconciler;
    private final TimeProvider timeProvider;
    private final ObjectMapper objectMapper;
    private final String cutoffIso;
    private volatile int exitCode = 0;

    public ReconcileCliRunner(
            BookingReconciler reconciler,
            TimeProvider timeProvider,
            ObjectMapper objectMapper,
            @Value("${slotlab.reconcile.cutoff:}") String cutoffIso
    ) {
        this.reconciler = reconciler;
        this.timeProvider = timeProvider;
        this.objectMapper = objectMapper;
        this.cutoffIso = cutoffIso;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        Instant cutoff = (cutoffIso == null || cutoffIso.isBlank())
                ? timeProvider.now()
                : Instant.parse(cutoffIso.trim());
        BookingReconciler.ReconcileReport report = reconciler.reconcile(cutoff);

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("cutoffUtc", cutoff.toString());
        summary.put("clean", report.isClean());
        summary.put("totalReservations", report.totalReservations());
        summary.put("slotClaimMismatchCount", report.slotClaimMismatches().size());
        summary.put("quotaViolationCount", report.quotaViolations().size());
        summary.put("overlapViolationCount", report.overlapViolations().size());
        summary.put("startAtMismatchCount", report.startAtMismatches().size());
        summary.put("overdueHeldCount", report.overdueHeldCount());
        summary.put("quarantinedCount", report.quarantinedCount());
        summary.put("oldestOverdueExpiresAt",
                report.oldestOverdueExpiresAt() == null ? null : report.oldestOverdueExpiresAt().toString());

        System.out.println(objectMapper.writeValueAsString(summary));
        this.exitCode = report.isClean() ? 0 : 2;
    }

    @Override
    public int getExitCode() {
        return exitCode;
    }
}
