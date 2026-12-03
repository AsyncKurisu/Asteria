package dev.asteria.storage;

import java.time.Instant;

/** Renewal outcome. Rejection conveys no usable grant and never changes execution state. */
public final class LeaseRenewalResult {
    private final TransitionDisposition disposition;
    private final Instant leaseExpireAt;
    private final Long remainingLeaseMillis;
    private final String message;
    private final String rejectionCode;

    LeaseRenewalResult(TransitionDisposition disposition, Instant leaseExpireAt,
                       Long remainingLeaseMillis, String message) {
        this(disposition, leaseExpireAt, remainingLeaseMillis, message, null);
    }

    LeaseRenewalResult(TransitionDisposition disposition, Instant leaseExpireAt,
                       Long remainingLeaseMillis, String message, String rejectionCode) {
        this.disposition = disposition;
        this.leaseExpireAt = leaseExpireAt;
        this.remainingLeaseMillis = remainingLeaseMillis;
        this.message = message;
        this.rejectionCode = rejectionCode;
    }

    static LeaseRenewalResult rejected(String message) {
        return new LeaseRenewalResult(TransitionDisposition.REJECTED, null, null, message);
    }

    static LeaseRenewalResult rejected(String message, String rejectionCode) {
        return new LeaseRenewalResult(TransitionDisposition.REJECTED, null, null, message, rejectionCode);
    }

    public String getRejectionCode() {
        return rejectionCode;
    }

    public TransitionDisposition getDisposition() {
        return disposition;
    }
    public Instant getLeaseExpireAt() {
        return leaseExpireAt;
    }
    public Long getRemainingLeaseMillis() {
        return remainingLeaseMillis;
    }
    public String getMessage() {
        return message;
    }
}
