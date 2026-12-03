package dev.asteria.storage;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class BucketAssignmentTest {
    @Test
    void usesFloorModIncludingMinimumHashAndRejectsInvalidInputs() {
        assertEquals(Math.floorMod("polygenelubricants".hashCode(), 63),
                BucketAssignment.bucketFor("polygenelubricants", 63));
        assertEquals(0, BucketAssignment.bucketFor("anything", 1));
        assertThrows(IllegalArgumentException.class, () -> BucketAssignment.bucketFor("x", 0));
        assertThrows(IllegalArgumentException.class, () -> BucketAssignment.bucketFor(null, 64));
    }
}
