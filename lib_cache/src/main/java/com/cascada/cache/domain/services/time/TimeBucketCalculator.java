package com.cascada.cache.domain.services.time;

import com.cascada.cache.domain.models.time.BucketMath;
import com.cascada.cache.domain.models.time.CacheTimeConstants;
import com.cascada.cache.domain.models.time.DailyBuckets;
import com.cascada.cache.domain.models.time.GapPlan;
import com.cascada.cache.domain.models.time.TimeRange;
import com.cascada.cache.domain.exceptions.BucketEnumerationLimitExceededException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Pure day-bucket math, ported line-for-line from {@code TimeBucketCalculator} in
 * {@code time_utils.py} (itself an exact copy of {@code CacheExecutionEngine._get_daily_buckets},
 * lines 105-145).
 *
 * <p>The head/body/tail split is correctness-critical: it decides which whole days can be served
 * from cache and which partial edges must be recomputed. Bucket alignment uses floor division, matching
 * Python's {@code //} across the full timestamp domain.
 */
public final class TimeBucketCalculator {

    /** Hard ceiling for a single materialized bucket plan (about 27 years at daily granularity). */
    public static final int MAX_BUCKETS_PER_PLAN = 10_000;

    private final long secondsPerBucket;

    public TimeBucketCalculator() {
        this(CacheTimeConstants.SECONDS_PER_DAY);
    }

    public TimeBucketCalculator(long secondsPerBucket) {
        // Mirrors the Python guard: a non-positive value falls back to one day.
        this.secondsPerBucket = secondsPerBucket > 0 ? secondsPerBucket : CacheTimeConstants.SECONDS_PER_DAY;
    }

    /** Ported from {@code _get_daily_buckets(start_ts, end_ts)}. */
    public DailyBuckets getDailyBuckets(long startTimestampSeconds, long endTimestampSeconds) {
        if (endTimestampSeconds < startTimestampSeconds) {
            throw new IllegalArgumentException("endTimestampSeconds must not be before startTimestampSeconds");
        }
        // Use BigInteger for the aligned boundaries: the containing bucket for Long.MIN_VALUE can
        // begin just outside the long domain, and the last bucket's inclusive end can exceed MAX.
        // Those cases are partial edges, not arithmetic failures or cacheable complete buckets.
        BigInteger width = BigInteger.valueOf(secondsPerBucket);
        BigInteger start = BigInteger.valueOf(startTimestampSeconds);
        BigInteger end = BigInteger.valueOf(endTimestampSeconds);
        BigInteger firstDayStart = BucketMath.floor(start, width);
        BigInteger lastDayStart = BucketMath.floor(end, width);

        Optional<TimeRange> head = Optional.empty();
        Optional<TimeRange> tail = Optional.empty();

        BigInteger firstFullDay;
        if (start.compareTo(firstDayStart) > 0) {
            // Query starts after midnight -> partial HEAD day.
            BigInteger firstDayEnd = firstDayStart.add(width).subtract(BigInteger.ONE);
            long headEnd = end.min(firstDayEnd).longValueExact();
            head = Optional.of(new TimeRange(startTimestampSeconds, headEnd));
            firstFullDay = firstDayStart.add(width);
        } else {
            firstFullDay = firstDayStart;
        }

        BigInteger lastDayEnd = lastDayStart.add(width).subtract(BigInteger.ONE);
        BigInteger lastFullDay;
        if (end.compareTo(lastDayEnd) < 0) {
            // Query ends before midnight -> partial TAIL day.
            long tailStart = start.max(lastDayStart).longValueExact();
            tail = Optional.of(new TimeRange(tailStart, endTimestampSeconds));
            lastFullDay = lastDayStart.subtract(width);
        } else {
            lastFullDay = lastDayStart;
        }

        long bucketCount = 0;
        if (firstFullDay.compareTo(lastFullDay) <= 0) {
            BigInteger distance = lastFullDay.subtract(firstFullDay);
            BigInteger count = distance.divide(width).add(BigInteger.ONE);
            requireWithinPlanLimit(count);
            bucketCount = count.longValueExact();
        }

        List<Long> body = new ArrayList<>((int) bucketCount);
        for (long index = 0; index < bucketCount; index++) {
            BigInteger bucketStart = firstFullDay.add(width.multiply(BigInteger.valueOf(index)));
            try {
                body.add(bucketStart.longValueExact());
            } catch (ArithmeticException outsideLongDomain) {
                throw new BucketEnumerationLimitExceededException(MAX_BUCKETS_PER_PLAN);
            }
        }

        return new DailyBuckets(head, body, tail);
    }

    /**
     * Like {@link #getDailyBuckets}, but a body bucket that has not finished at {@code nowSeconds} is
     * live data: it and everything after it move into the tail so they are always computed, never cached.
     */
    public DailyBuckets getCompletedBuckets(long startTimestampSeconds, long endTimestampSeconds, long nowSeconds) {
        DailyBuckets buckets = getDailyBuckets(startTimestampSeconds, endTimestampSeconds);
        return buckets.body().stream()
                .filter(bucketStart -> bucketStart > nowSeconds - secondsPerBucket)
                .findFirst()
                .map(firstLiveBucket -> new DailyBuckets(buckets.head(),
                        buckets.body().stream().filter(bucketStart -> bucketStart < firstLiveBucket).toList(),
                        Optional.of(new TimeRange(firstLiveBucket, endTimestampSeconds))))
                .orElse(buckets);
    }

    /** Start of the bucket containing {@code nowSeconds}; every earlier bucket is complete. */
    public long currentBucketStart(long nowSeconds) {
        return BucketMath.floor(nowSeconds, secondsPerBucket);
    }

    /**
     * Throws when the complete buckets of {@code width} seconds between {@code startSeconds} and
     * {@code endSeconds} exceed {@link #MAX_BUCKETS_PER_PLAN}; the warmer applies the same plan limit.
     */
    public static void requireEnumerableWindow(long startSeconds, long endSeconds, long width) {
        BigInteger bucketWidth = BigInteger.valueOf(width);
        BigInteger firstBucketEnd = BucketMath.floor(BigInteger.valueOf(startSeconds), bucketWidth)
                .add(bucketWidth).subtract(BigInteger.ONE);
        BigInteger end = BigInteger.valueOf(endSeconds);
        if (firstBucketEnd.compareTo(end) <= 0) {
            requireWithinPlanLimit(end.subtract(firstBucketEnd).divide(bucketWidth).add(BigInteger.ONE));
        }
    }

    private static void requireWithinPlanLimit(BigInteger bucketCount) {
        if (bucketCount.compareTo(BigInteger.valueOf(MAX_BUCKETS_PER_PLAN)) > 0) {
            throw new BucketEnumerationLimitExceededException(MAX_BUCKETS_PER_PLAN);
        }
    }

    /**
     * Ported from {@code calculate_gaps}. Returns the head/tail partial edges plus only those whole
     * body days that are not already cached, so the Spark gap query covers exactly the missing data.
     */
    public GapPlan calculateGaps(long startTimestampSeconds, long endTimestampSeconds, List<Long> cachedDays) {
        DailyBuckets buckets = getDailyBuckets(startTimestampSeconds, endTimestampSeconds);
        // O(1) membership: cachedDays arrives as a List, and List.contains inside the body loop made
        // gap analysis O(body x cached) — noticeable on year-long windows.
        Set<Long> cachedDaySet = new HashSet<>(cachedDays);
        List<Long> missingBody = new ArrayList<>();
        for (long day : buckets.body()) {
            if (!cachedDaySet.contains(day)) {
                missingBody.add(day);
            }
        }
        return new GapPlan(buckets.head(), missingBody, buckets.tail());
    }

    public long secondsPerBucket() {
        return secondsPerBucket;
    }
}
