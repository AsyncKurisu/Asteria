package dev.asteria.storage;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AttemptRecoveryMetadataTest {
    @Test
    void terminalTransitionPreservesOriginalAuthorizingBucketEpoch() {
        Instant now = Instant.now();
        String taskId = UUID.randomUUID().toString();
        TaskAttempt running = new TaskAttempt(UUID.randomUUID().toString(), taskId, 1, "worker",
                AttemptStatus.RUNNING, now.minusSeconds(5), now.minusSeconds(4), null,
                null, null, null, null, null, now.minusSeconds(5), now,
                9L, now.plusSeconds(60), 3, 17L);
        TaskEvent result = TaskEvent.report(TaskEvent.Type.SUCCESS, taskId, UUID.randomUUID().toString(),
                UUID.randomUUID().toString(), 1, 9L, "worker", now, "\"done\"", null, null, true, null);

        AttemptStateMachine.Decision decision = new AttemptStateMachine().transition(running, result);

        assertEquals(TransitionDisposition.APPLIED, decision.getDisposition());
        assertEquals(17L, decision.getAttempt().getAuthorizingBucketEpoch());
        assertEquals(running.getLeaseExpireAt(), decision.getAttempt().getLeaseExpireAt());
        assertEquals(running.getLeaseRenewSeq(), decision.getAttempt().getLeaseRenewSeq());
    }
}
