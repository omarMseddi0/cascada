package com.cascada.app.app.api;

import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.cascada.cache.domain.models.warming.WarmingReport;
import java.util.Optional;

/**
 * Cache administration request validation shared by the HTTP and gRPC adapters.
 */
final class CacheAdministrationRequests {

    private CacheAdministrationRequests() {
    }

    /** Flushes everything, or only the bucket keys under {@code prefix} when one is given. */
    static long flush(FlushCacheUseCase flush, Optional<String> prefix) {
        if (prefix.isEmpty()) {
            return flush.flushEverything();
        }
        String keyPrefix = prefix.get();
        if (keyPrefix.isBlank()) throw new InvalidRequestException("prefix must not be blank");
        return flush.flushKeyPrefix(keyPrefix);
    }

    static WarmingReport warm(WarmCacheUseCase warm, long start, long end, boolean forceOverwrite) {
        if (start == 0 && end == 0) throw new InvalidRequestException("start and end are required");
        if (start > end) throw new InvalidRequestException("start must be <= end");
        return warm.warmCycle(start, end, forceOverwrite);
    }
}
