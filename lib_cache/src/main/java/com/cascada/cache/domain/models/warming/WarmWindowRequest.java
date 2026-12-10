package com.cascada.cache.domain.models.warming;

import com.cascada.cache.domain.exceptions.InvalidWarmWindowException;
import lombok.Builder;

@Builder
public record WarmWindowRequest(long startTimestampSeconds, long endTimestampSeconds, boolean forceOverwrite) {
    public WarmWindowRequest {
        if (startTimestampSeconds == 0 && endTimestampSeconds == 0) {
            throw new InvalidWarmWindowException("start and end are required");
        }
        if (startTimestampSeconds > endTimestampSeconds) {
            throw new InvalidWarmWindowException("start must be <= end");
        }
    }
}
