package com.cascada.cache.infra.tracking;

import com.cascada.cache.domain.models.key.CacheKeyConstants;
import com.cascada.cache.domain.models.query.PopularQuery;
import com.cascada.cache.domain.ports.out.QueryPopularityPort;
import com.cascada.cache.infra.models.tracking.PopularityObservation;
import com.cascada.identity.domain.models.QueryHash;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.StringCodec;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

/**
 * Durable Layer-2 popularity in Valkey: {@code QT:V1:TOP} ranks hashes by cumulative hits and
 * {@code QT:V1:META:<hash>} keeps the physical SQL under a sliding retention, so a query unused for longer
 * than the retention drops out of the top-N and popular queries survive restarts.
 *
 * <p>Observations accumulate in a bounded in-memory buffer. A background thread submits one
 * atomic update per batch every ten seconds; the request path never performs Redis I/O.
 */
public final class ValkeyQueryPopularityAdapter implements QueryPopularityPort, AutoCloseable {

    // A failed flush restores the entire batch. Reject incompatible metadata before
    // incrementing any score, including scores of healthy members in the same batch.
    private static final String PUBLISH = """
            for i = 2, #KEYS do
                local kind = redis.call('TYPE', KEYS[i]).ok
                if kind ~= 'none' and kind ~= 'hash' then
                    return redis.error_reply('ERR invalid popularity metadata')
                end
            end
            for i = 2, #KEYS do
                local j = 3 * (i - 2) + 3
                redis.call('ZINCRBY', KEYS[1], ARGV[j+1], ARGV[j])
                redis.call('HSET', KEYS[i], ARGV[1], ARGV[j+2])
                redis.call('EXPIRE', KEYS[i], ARGV[2])
            end
            return 1
            """;
    private static final String PRUNE = """
            for i = 2, #KEYS do
                if redis.call('HEXISTS', KEYS[i], ARGV[1]) == 0 then
                    redis.call('ZREM', KEYS[1], ARGV[i])
                end
            end
            return 1
            """;
    private static final String PHYSICAL_SQL_FIELD = "physical_sql";
    /** Over-read the ranking because members whose metadata expired are skipped and pruned. */
    private static final int EXPIRED_MEMBER_HEADROOM = 3;

    private final RedisClient redisClient;
    private final StatefulRedisConnection<String, String> connection;
    private final Duration retention;
    private final java.util.Map<QueryHash, PopularityObservation> pending = new java.util.LinkedHashMap<>();
    private final Object flushLock = new Object();
    private final java.util.concurrent.ScheduledExecutorService flusher;
    private volatile boolean closed;
    private static final int MAX_PENDING = 10_000;
    private static final java.util.logging.Logger LOGGER = java.util.logging.Logger.getLogger(ValkeyQueryPopularityAdapter.class.getName());

    public ValkeyQueryPopularityAdapter(String redisUniformResourceIdentifier, Duration retention) {
        this.retention = Objects.requireNonNull(retention, "retention");
        this.redisClient = RedisClient.create(redisUniformResourceIdentifier);
        this.connection = redisClient.connect(StringCodec.UTF8);
        this.flusher = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon(true).name("query-popularity-flush").factory());
        flusher.scheduleWithFixedDelay(this::flush, 10, 10, java.util.concurrent.TimeUnit.SECONDS);
    }

    @Override
    public void recordObservation(QueryHash queryHash, String physicalSql) {
        synchronized (pending) {
            if (closed) return;
            PopularityObservation previous = pending.get(queryHash);
            if (previous == null && pending.size() >= MAX_PENDING) return;
            pending.put(queryHash, new PopularityObservation(physicalSql, previous == null ? 1 : previous.count() + 1));
        }
    }

    private void flush() {
        synchronized (flushLock) {
            java.util.Map<QueryHash, PopularityObservation> batch;
            synchronized (pending) {
                if (pending.isEmpty()) return;
                batch = new java.util.LinkedHashMap<>(pending);
                pending.clear();
            }
            try {
                RedisAsyncCommands<String, String> commands = connection.async();
                var keys = new java.util.ArrayList<String>();
                var args = new java.util.ArrayList<String>();
                keys.add(CacheKeyConstants.QUERY_TRACKER_TOP_SORTED_SET_KEY);
                args.add(PHYSICAL_SQL_FIELD);
                args.add(Long.toString(retention.toSeconds()));
                batch.forEach((hash, observation) -> {
                    keys.add(metadataKey(hash.value()));
                    args.add(hash.value());
                    args.add(Long.toString(observation.count()));
                    args.add(observation.sql());
                });
                commands.eval(PUBLISH, ScriptOutputType.INTEGER, keys.toArray(String[]::new),
                                args.toArray(String[]::new)).toCompletableFuture()
                        .get(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                restore(batch);
            } catch (Exception unavailable) {
                restore(batch);
                LOGGER.warning("popularity flush failed; bounded observations retained for retry: "
                        + unavailable.getClass().getSimpleName());
            }
        }
    }

    private void restore(java.util.Map<QueryHash, PopularityObservation> batch) {
        synchronized (pending) {
            batch.forEach((hash, old) -> {
                PopularityObservation current = pending.get(hash);
                if (current != null) pending.put(hash, new PopularityObservation(current.sql(), current.count() + old.count()));
                else if (pending.size() < MAX_PENDING) pending.put(hash, old);
            });
        }
    }

    @Override
    public long hitCount(QueryHash queryHash) {
        flush();
        return Optional.ofNullable(connection.sync().zscore(
                        CacheKeyConstants.QUERY_TRACKER_TOP_SORTED_SET_KEY, queryHash.value()))
                .map(Double::longValue)
                .orElse(0L);
    }

    @Override
    public List<PopularQuery> topByPopularity(int limit) {
        flush();
        if (limit == 0) {
            return List.of();
        }
        RedisAsyncCommands<String, String> commands = connection.async();
        List<String> rankedHashes = connection.sync().zrevrange(CacheKeyConstants.QUERY_TRACKER_TOP_SORTED_SET_KEY,
                0, (long) limit * EXPIRED_MEMBER_HEADROOM - 1);
        List<CompletableFuture<String>> pendingPhysicalSql = rankedHashes.stream()
                .map(hash -> commands.hget(metadataKey(hash), PHYSICAL_SQL_FIELD).toCompletableFuture())
                .toList();
        List<String> physicalSql = pendingPhysicalSql.stream().map(CompletableFuture::join).toList();
        String[] expiredHashes = IntStream.range(0, rankedHashes.size())
                .filter(index -> physicalSql.get(index) == null)
                .mapToObj(rankedHashes::get)
                .toArray(String[]::new);
        if (expiredHashes.length > 0) {
            var keys = new String[expiredHashes.length + 1];
            var fields = new String[expiredHashes.length + 1];
            keys[0] = CacheKeyConstants.QUERY_TRACKER_TOP_SORTED_SET_KEY;
            fields[0] = PHYSICAL_SQL_FIELD;
            for (int i = 0; i < expiredHashes.length; i++) {
                keys[i + 1] = metadataKey(expiredHashes[i]);
                fields[i + 1] = expiredHashes[i];
            }
            commands.eval(PRUNE, ScriptOutputType.INTEGER, keys, fields);
        }
        return IntStream.range(0, rankedHashes.size())
                .filter(index -> physicalSql.get(index) != null)
                .mapToObj(index -> new PopularQuery(new QueryHash(rankedHashes.get(index)), physicalSql.get(index)))
                .limit(limit)
                .toList();
    }

    private static String metadataKey(String queryHash) {
        return CacheKeyConstants.QUERY_TRACKER_META_KEY_PREFIX + ":" + queryHash;
    }

    @Override
    public void close() {
        closed = true;
        flusher.shutdown();
        flush();
        connection.close();
        redisClient.shutdown();
    }
}
