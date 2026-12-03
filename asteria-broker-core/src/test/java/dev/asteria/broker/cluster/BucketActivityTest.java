package dev.asteria.broker.cluster;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BucketActivityTest {
    @Test
    void tracksQueuedDispatchAndCallbacksSeparatelyByBucket() {
        BucketActivity activity = new BucketActivity();
        assertTrue(activity.isIdle(1));
        var dispatch = activity.begin(1);
        var callback = activity.begin(1);
        assertFalse(activity.isIdle(1));
        assertTrue(activity.isIdle(2));
        dispatch.close();
        assertFalse(activity.isIdle(1));
        callback.close();
        callback.close();
        assertTrue(activity.isIdle(1));
    }
}
