package com.cascada.cache.infra.cache;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cube.CubeColumns;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.key.CacheKeyConstants;
import com.cascada.cache.domain.ports.out.ExactCubeStorePort;
import com.cascada.cache.infra.serialization.CacheFrameCodec;
import io.lettuce.core.Range;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

/** Scoped shape index referring to the ordinary bucket payloads. */
final class ValkeyExactCubeStore implements ExactCubeStorePort {
    static final String PREFIX = "QC:V4:exact:v2:";
    static final String LEGACY_PREFIX = "QC:V4:exact:v1:";
    private static final String MANIFEST = PREFIX + "manifest:";
    private static final byte[] MANIFEST_INDEX = bytes("index");
    private static final byte[] MANIFEST_DESCRIPTOR = bytes("descriptor");
    private static final String POSTINGS = ":bucket-postings:";
    private static final String IS_PUBLISHED = """
            if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
            local fields = redis.call('HMGET', KEYS[2], 'descriptor', 'index', 'postings')
            if not fields[1] or not fields[2] or not fields[3] then return 0 end
            local postings = cjson.decode(fields[3])
            if #postings == 0 then return 0 end
            for _, posting in ipairs(postings) do
                if not redis.call('ZSCORE', posting, KEYS[1]) then return 0 end
            end
            return 1
            """;
    private static final String PUBLISH = """
            if redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
            local previous = redis.call('HGET', KEYS[4], 'postings')
            local postings = {}
            for i = 5, #KEYS do
                local kind = redis.call('TYPE', KEYS[i]).ok
                if kind ~= 'none' and kind ~= 'zset' then
                    return redis.error_reply('ERR invalid cube posting type')
                end
                postings[#postings + 1] = KEYS[i]
            end
            if previous then
                for _, posting in ipairs(cjson.decode(previous)) do
                    if redis.call('TYPE', posting).ok == 'zset' then
                        redis.call('ZREM', posting, KEYS[1])
                    end
                end
            end
            for _, posting in ipairs(postings) do
                redis.call('ZADD', posting, ARGV[4], KEYS[1])
                redis.call('PEXPIRE', posting, ARGV[3], 'GT')
                if redis.call('PTTL', posting) == -1 then redis.call('PEXPIRE', posting, ARGV[3]) end
            end
            redis.call('HSET', KEYS[4], 'descriptor', ARGV[5], 'postings', cjson.encode(postings), 'index', ARGV[7])
            redis.call('PEXPIRE', KEYS[4], ARGV[3])
            redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
            redis.call('SET', KEYS[3], ARGV[6])
            return 1
            """;
    private static final String RETIRE_MANIFEST = """
            local function retire(bucket, manifest)
                if redis.call('TYPE', manifest).ok == 'hash' then
                    local postings = redis.call('HGET', manifest, 'postings')
                    if postings then
                        for _, posting in ipairs(cjson.decode(postings)) do
                            if redis.call('TYPE', posting).ok == 'zset' then
                                redis.call('ZREM', posting, bucket)
                            end
                        end
                    end
                end
                redis.call('DEL', manifest)
            end
            """;
    // Posting sets can outlive individual manifests. Check again inside Valkey:
    // a concurrent warm may already have published a fresh bucket under this key.
    private static final String PRUNE_EXPIRED = """
            for i = 1, #ARGV do
                if redis.call('EXISTS', KEYS[i]) == 0 then
                    for j = #ARGV + 1, #KEYS do
                        redis.call('ZREM', KEYS[j], ARGV[i])
                    end
                end
            end
            return 1
            """;
    private static final String FORGET_REFERENCE = RETIRE_MANIFEST + """
            if redis.call('HGET', KEYS[2], 'descriptor') == ARGV[1] then retire(KEYS[1], KEYS[2]) end
            return 1
            """;
    private static final String REMOVE_BUCKETS = RETIRE_MANIFEST + """
            local removed = 0
            for i = 2, #KEYS, 2 do
                removed = removed + redis.call('DEL', KEYS[i])
                retire(KEYS[i], KEYS[i + 1])
            end
            redis.call('SET', KEYS[1], ARGV[1])
            return removed
            """;
    private static final String REMOVE_CORRUPT_BUCKET = RETIRE_MANIFEST + """
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            redis.call('DEL', KEYS[1])
            retire(KEYS[1], KEYS[2])
            redis.call('SET', KEYS[3], ARGV[2])
            return 1
            """;
    private final ValkeyCacheBackendAdapter backend;
    private final RedisCommands<byte[], byte[]> commands;
    private final RedisAsyncCommands<byte[], byte[]> reads;
    private final CacheFrameCodec serializer;
    private final byte[] fenceKey;
    private final byte[] revisionKey;

    ValkeyExactCubeStore(ValkeyCacheBackendAdapter backend, RedisCommands<byte[], byte[]> commands,
                         RedisAsyncCommands<byte[], byte[]> reads, CacheFrameCodec serializer,
                         String fenceKey, String revisionKey) {
        this.backend = backend;
        this.commands = commands;
        this.reads = reads;
        this.serializer = serializer;
        this.fenceKey = bytes(fenceKey);
        this.revisionKey = bytes(revisionKey);
    }

    @Override
    public List<ExactCubeFragment> candidates(CubePopulation population, CubeInterval interval,
                                             List<String> grain, Set<CubeMeasure> measures) {
        return candidates(population, List.of(interval), grain, measures);
    }

    @Override
    public List<ExactCubeFragment> candidates(CubePopulation population, List<CubeInterval> intervals,
                                             List<String> grain, Set<CubeMeasure> measures) {
        QueryCancellation.requireCurrentActive();
        if (intervals.isEmpty() || measures.isEmpty()) return List.of();
        String index = index(population);
        byte[] expectedIndex = bytes(index);
        var rangesByStart = new TreeMap<Long, CubeInterval>();
        intervals.forEach(interval -> rangesByStart.put(interval.start(), interval));
        var scoreRanges = rangesByStart.values().stream().map(ValkeyExactCubeStore::scoreRange).toList();
        var postings = measures.stream().sorted().map(measure -> grain.isEmpty()
                ? List.of(posting(index, measure, ""))
                : grain.stream().map(column -> posting(index, measure, column)).toList()).toList();

        var buckets = candidateBuckets(scoreRanges, postings);
        var replies = backend.readCubeManifests(buckets.stream().map(ValkeyExactCubeStore::manifestKey).toList(),
                MANIFEST_INDEX, MANIFEST_DESCRIPTOR);
        var manifests = new ArrayList<ExactCubeFragment>();
        var missing = new ArrayList<String>();
        var bucket = buckets.iterator();
        for (var fields : replies) {
            QueryCancellation.requireCurrentActive();
            String expectedBucket = bucket.next();
            if (fields.size() != 2 || fields.get(1) == null) {
                missing.add(expectedBucket);
                continue;
            }
            if (!Arrays.equals(expectedIndex, fields.get(0))) continue;
            var fragment = parseManifest(population, fields.get(1));
            // A manifest can be replaced between the posting read and HMGET. Its current
            // metadata must independently satisfy the requested grain, measures and interval.
            if (fragment == null || !expectedBucket.equals(fragment.bucketKey()) || !fragment.grain().containsAll(grain)
                    || Collections.disjoint(fragment.measures(), measures)) continue;
            var range = rangesByStart.floorEntry(fragment.interval().start());
            if (range != null && range.getValue().contains(fragment.interval())) manifests.add(fragment);
        }
        if (!missing.isEmpty()) {
            var keys = new ArrayList<byte[]>();
            missing.forEach(key -> keys.add(manifestKey(key)));
            for (CubeMeasure measure : measures) {
                keys.add(posting(index, measure, ""));
                grain.forEach(column -> keys.add(posting(index, measure, column)));
            }
            commands.eval(PRUNE_EXPIRED, ScriptOutputType.INTEGER, keys.toArray(byte[][]::new),
                    missing.stream().map(ValkeyExactCubeStore::bytes).toArray(byte[][]::new));
        }
        return List.copyOf(manifests);
    }

    private Set<String> candidateBuckets(List<Range<Double>> ranges, List<List<byte[]>> postings) {
        int width = postings.getFirst().size();
        var counts = new ArrayList<RedisFuture<Long>>();
        if (width > 1) {
            for (var range : ranges) {
                for (var group : postings) {
                    for (var key : group) counts.add(reads.zcount(key, range));
                }
            }
        }
        var sizes = backend.awaitReplies("cube posting ZCOUNT", counts);
        var requests = new ArrayList<RedisFuture<List<byte[]>>>();
        int offset = 0;
        for (var range : ranges) {
            for (var group : postings) {
                QueryCancellation.requireCurrentActive();
                if (width == 1) {
                    requests.add(reads.zrangebyscore(group.getFirst(), range));
                    continue;
                }
                int smallest = 0;
                for (int column = 1; column < width; column++) {
                    if (sizes.get(offset + column) < sizes.get(offset + smallest)) smallest = column;
                }
                if (sizes.get(offset + smallest) > 0) {
                    requests.add(reads.zrangebyscore(group.get(smallest), range));
                }
                offset += width;
            }
        }
        var buckets = new LinkedHashSet<String>();
        for (var range : backend.awaitReplies("cube posting ZRANGEBYSCORE", requests)) {
            for (byte[] key : range) buckets.add(new String(key, StandardCharsets.UTF_8));
        }
        return buckets;
    }

    private static Range<Double> scoreRange(CubeInterval interval) {
        // Scores are doubles. Widen by the rounding unit and check exact endpoints after discovery.
        double start = interval.start();
        double end = interval.end();
        return Range.create(start - Math.max(1, Math.ulp(start)), end + Math.max(1, Math.ulp(end)));
    }

    @Override
    public void visitBuckets(List<ExactCubeFragment> manifests, BiConsumer<Integer, Optional<ResultFrame>> visitor) {
        backend.visitVerifiedKeys(manifests.stream().map(ExactCubeFragment::bucketKey).toList(), (i, payload) -> {
            var manifest = manifests.get(i);
            return payload.length == manifest.compressedBytes() && digest(payload).equals(manifest.digest());
        }, (i, result) -> {
            if (result.isEmpty()) {
                var manifest = manifests.get(i);
                commands.eval(FORGET_REFERENCE, ScriptOutputType.INTEGER,
                        new byte[][] {bytes(manifest.bucketKey()), manifestKey(manifest.bucketKey())},
                        bytes(descriptor(manifest)));
            }
            visitor.accept(i, result);
        });
    }

    @Override
    public boolean isPublished(String key) {
        QueryCancellation.requireCurrentActive();
        Long present = commands.eval(IS_PUBLISHED, ScriptOutputType.INTEGER,
                new byte[][] {bytes(key), manifestKey(key)});
        return Long.valueOf(1L).equals(present);
    }

    @Override
    public boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation,
                               CubePopulation population, CubeInterval interval, List<String> grain, CubeColumns columns,
                               String sourceCertificate) {
        QueryCancellation.requireCurrentActive();
        if (!CacheKeyConstants.isBucketKey(key)) throw new IllegalArgumentException("expected an ordinary bucket key");
        if (ttl.toMillis() <= 0) throw new IllegalArgumentException("bucket TTL must be positive");
        byte[] payload = serializer.serialize(frame);
        int expanded = ByteBuffer.wrap(payload).getInt();
        var manifest = ExactCubeFragment.builder()
                .generation(generation + "/" + UUID.randomUUID())
                .population(population)
                .interval(interval)
                .grain(grain)
                .measures(columns.measures())
                .rows(frame.rowCount())
                .compressedBytes(payload.length)
                .decodedBytes(expanded)
                .digest(digest(payload))
                .bucketKey(key)
                .columns(columns)
                .sourceCertificate(sourceCertificate)
                .build();
        Long stored = commands.eval(PUBLISH, ScriptOutputType.INTEGER, manifestKeys(manifest),
                bytes(generation), payload, bytes(Long.toString(ttl.toMillis())),
                bytes(Long.toString(interval.start())), bytes(descriptor(manifest)), bytes(UUID.randomUUID().toString()),
                bytes(index(population)));
        return Long.valueOf(1L).equals(stored);
    }

    private static String index(CubePopulation population) {
        var source = population.source();
        var fields = List.of(source.path(), source.tableId(), source.schema(),
                source.semantics(), source.accessScope(), population.timeColumn(), population.predicate(), population.input());
        StringBuilder key = new StringBuilder();
        fields.forEach(field -> key.append(field.length()).append(':').append(field));
        return PREFIX + "index:" + digest(bytes(key.toString())) + POSTINGS;
    }

    private byte[][] manifestKeys(ExactCubeFragment manifest) {
        String index = index(manifest.population());
        var keys = new ArrayList<byte[]>();
        keys.add(bytes(manifest.bucketKey()));
        keys.add(fenceKey);
        keys.add(revisionKey);
        keys.add(manifestKey(manifest.bucketKey()));
        for (CubeMeasure measure : manifest.measures().stream().sorted().toList()) {
            keys.add(posting(index, measure, ""));
            manifest.grain().forEach(column -> keys.add(posting(index, measure, column)));
        }
        return keys.toArray(byte[][]::new);
    }

    private static byte[] posting(String index, CubeMeasure measure, String column) {
        return bytes(index + measure.name() + ":" + column);
    }

    private static String descriptor(ExactCubeFragment fragment) {
        return String.join("|", fragment.generation(), Long.toString(fragment.interval().start()),
                Long.toString(fragment.interval().end()), String.join(",", fragment.grain()),
                fragment.measures().stream().sorted().map(Enum::name).collect(Collectors.joining(",")),
                Integer.toString(fragment.rows()), Integer.toString(fragment.compressedBytes()),
                Integer.toString(fragment.decodedBytes()), fragment.digest(), fragment.bucketKey(),
                fragment.columns().count(), fragment.sourceCertificate(),
                fragment.columns().sum() == null ? "" : fragment.columns().sum());
    }

    private static ExactCubeFragment parseManifest(CubePopulation population, byte[] descriptor) {
        String[] fields = new String(descriptor, StandardCharsets.UTF_8).split("[|]", -1);
        if ((fields.length != 12 && fields.length != 13) || !fields[8].matches("[a-f0-9]{64}")
                || !CacheKeyConstants.isBucketKey(fields[9])) return null;
        try {
            UUID.fromString(fields[0].substring(fields[0].lastIndexOf('/') + 1));
            var measures = EnumSet.noneOf(CubeMeasure.class);
            for (String measure : fields[4].split(",")) measures.add(CubeMeasure.valueOf(measure));
            List<String> grain = fields[3].isEmpty() ? List.of() : List.of(fields[3].split(","));
            // Twelve-field manifests were written by AVG-only producers.
            CubeColumns columns = fields.length == 12 ? CubeColumns.average(fields[10])
                    : new CubeColumns(fields[12].isEmpty() ? null : fields[12], fields[10]);
            if (!columns.measures().equals(measures)) return null;
            return new ExactCubeFragment(fields[0], population,
                    new CubeInterval(Long.parseLong(fields[1]), Long.parseLong(fields[2])), grain, measures,
                    Integer.parseInt(fields[5]), Integer.parseInt(fields[6]), Integer.parseInt(fields[7]), fields[8], fields[9], columns, fields[11]);
        } catch (IllegalArgumentException | ArithmeticException corrupt) {
            return null;
        }
    }

    static long removeBuckets(RedisCommands<byte[], byte[]> commands, byte[] revisionKey, byte[] revision,
                              List<byte[]> buckets) {
        var keys = new ArrayList<byte[]>(1 + 2 * buckets.size());
        keys.add(revisionKey);
        for (byte[] bucket : buckets) {
            keys.add(bucket);
            keys.add(manifestKey(new String(bucket, StandardCharsets.UTF_8)));
        }
        return commands.eval(REMOVE_BUCKETS, ScriptOutputType.INTEGER, keys.toArray(byte[][]::new), revision);
    }

    static void removeCorruptBucket(RedisCommands<byte[], byte[]> commands, String key, byte[] payload,
                                    byte[] revisionKey, byte[] revision) {
        commands.eval(REMOVE_CORRUPT_BUCKET, ScriptOutputType.INTEGER,
                new byte[][] {bytes(key), manifestKey(key), revisionKey}, payload, revision);
    }

    private static byte[] manifestKey(String bucket) {
        return bytes(MANIFEST + bucket);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String digest(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
