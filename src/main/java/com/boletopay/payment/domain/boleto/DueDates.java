package com.boletopay.payment.domain.boleto;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

/** FEBRABAN due-date factor. The 4-digit factor restarted on 2025-02-22, so two bases are candidates. */
public final class DueDates {

    private static final LocalDate ORIGINAL_BASE = LocalDate.of(1997, 10, 7);
    private static final LocalDate ROLLOVER_BASE = LocalDate.of(2022, 5, 29);

    private DueDates() {}

    /** Picks the candidate date closest to today. Factor 0 means no due date. */
    public static Optional<LocalDate> fromFactor(int factor, LocalDate today) {
        if (factor == 0) {
            return Optional.empty();
        }
        LocalDate original = ORIGINAL_BASE.plusDays(factor);
        LocalDate rollover = ROLLOVER_BASE.plusDays(factor);
        long toOriginal = Math.abs(ChronoUnit.DAYS.between(today, original));
        long toRollover = Math.abs(ChronoUnit.DAYS.between(today, rollover));
        return Optional.of(toOriginal < toRollover ? original : rollover);
    }
}
