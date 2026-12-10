package com.cascada.cache.domain.models.admin;

import com.cascada.cache.domain.exceptions.InvalidCachePrefixException;
import com.cascada.cache.domain.models.key.CacheKeyConstants;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * What a flush operation applies to. Flush-all matches Cascada bucket keys, while prefix scopes
 * provide explicit operator-selected string prefixes for surgical eviction.
 *
 * <ul>
 *   <li>{@link #everything()} — every Cascada bucket key, leaving unrelated keys alone.</li>
 *   <li>{@link #forKeyPrefix(String)} — an explicit prefix such as one query-hash family or bucket-width band.</li>
 * </ul>
 */
public final class CacheScope {

    private final String keyPrefix;
    private final String description;
    private final boolean everything;
    private final Set<String> bucketStarts;

    private CacheScope(String keyPrefix, String description, boolean everything, Set<String> bucketStarts) {
        this.keyPrefix = keyPrefix;
        this.description = description;
        this.everything = everything;
        this.bucketStarts = bucketStarts;
    }

    public static CacheScope everything() {
        return new CacheScope("", "all Cascada buckets", true, Set.of());
    }

    public static CacheScope forKeyPrefix(String keyPrefix) {
        Objects.requireNonNull(keyPrefix, "keyPrefix");
        if (!keyPrefix.startsWith(CacheKeyConstants.CACHE_KEY_PREFIX + ":")) {
            throw new InvalidCachePrefixException(CacheKeyConstants.CACHE_KEY_PREFIX + ":");
        }
        return new CacheScope(keyPrefix, "prefix '" + keyPrefix + "'", false, Set.of());
    }

    /** Matches a set of bucket starts across all query hashes for the given bucket width. */
    public static CacheScope forBuckets(long bucketSeconds, Set<Long> bucketStarts) {
        if (bucketSeconds <= 0 || bucketStarts.isEmpty()) {
            throw new IllegalArgumentException("Bucket invalidation requires a positive width and bucket starts");
        }
        String prefix = CacheKeyConstants.CACHE_KEY_PREFIX + ":B" + bucketSeconds + ":";
        Set<String> starts = bucketStarts.stream().map(Object::toString).collect(Collectors.toUnmodifiableSet());
        return new CacheScope(prefix, "bucket starts " + starts, false, starts);
    }

    /** True when this scope covers the entire cache (no prefix filter). */
    public boolean isEverything() {
        return everything;
    }

    /** True iff {@code key} belongs to this scope. Flush-all is limited to Cascada bucket keys. */
    public boolean matches(String key) {
        if (everything) {
            return CacheKeyConstants.isBucketKey(key);
        }
        return CacheKeyConstants.isBucketKey(key) && key.startsWith(keyPrefix)
                && (bucketStarts.isEmpty() || bucketStarts.contains(key.substring(key.lastIndexOf(':') + 1)));
    }

    public String keyPrefix() {
        return keyPrefix;
    }

    @Override
    public String toString() {
        return description;
    }
}
