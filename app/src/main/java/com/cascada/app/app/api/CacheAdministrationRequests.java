package com.cascada.app.app.api;

import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import java.util.Optional;

/**
 * Cache administration request validation shared by the HTTP and gRPC adapters.
 */
public final class CacheAdministrationRequests {

    private CacheAdministrationRequests() {
    }

    /** Flushes everything, or only the bucket keys under {@code prefix} when one is given. */
    public static long flush(FlushCacheUseCase flush, Optional<String> prefix) {
        if (prefix.isEmpty()) {
            return flush.flushEverything();
        }
        String keyPrefix = prefix.get();
        if (keyPrefix.isBlank()) throw new InvalidRequestException("prefix must not be blank");
        return flush.flushKeyPrefix(keyPrefix);
    }
}
