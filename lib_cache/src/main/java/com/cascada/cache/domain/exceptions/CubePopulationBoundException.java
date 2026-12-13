package com.cascada.cache.domain.exceptions;

/** Identifies a failed proof of exact integral aggregation in the query trace. */
public final class CubePopulationBoundException extends IllegalStateException {
    public CubePopulationBoundException(long count) {
        super("Non-null group count outside the exact integral range: " + count);
    }
}
