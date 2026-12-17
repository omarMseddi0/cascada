package com.cascada.cache.domain.models.query;

import com.cascada.cache.domain.models.cube.ExactCubeFragment;

/** New whole-fragment reads at a boundary and cumulative coverage of the preceding plan. */
public record CubeCoverStep(CubeCoverStep previous, ExactCubeFragment first, ExactCubeFragment second,
                            long coveredSeconds, long ownSeconds, int reads) {
    public boolean preferredTo(CubeCoverStep other) {
        if (other == null) return true;
        if (coveredSeconds != other.coveredSeconds) return coveredSeconds > other.coveredSeconds;
        if (ownSeconds != other.ownSeconds) return ownSeconds > other.ownSeconds;
        return reads < other.reads;
    }
}
