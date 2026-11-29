package com.cascada.cache.adapter.out.cache;

import com.cascada.cache.application.execution.QueryCancellation;
import com.cascada.cache.application.port.out.CacheValueSerializerPort;
import com.cascada.cache.application.port.out.ExactCubeStorePort;
import com.cascada.cache.domain.frame.ResultFrame;
import com.cascada.cache.domain.key.CacheKeyConstants;
import com.cascada.cache.domain.model.cube.ExactCubeFragment;
import com.cascada.cache.domain.model.cube.CubePopulation;
import com.cascada.cache.domain.model.cube.CubeInterval;
import com.cascada.cache.domain.model.cube.CubeMeasure;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.sync.RedisCommands;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;

/** Scoped shape index referring to the ordinary bucket payloads. */
final class ValkeyExactCubeStore implements ExactCubeStorePort {
    static final String PREFIX = "QC:V4:exact:v2:";
    static final String LEGACY_PREFIX = "QC:V4:exact:v1:";
    private static final String MANIFEST = PREFIX + "manifest:";
    private static final String POSTINGS = ":bucket-postings:";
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
    private static final String CANDIDATES = """
            local result = {}
            local seen = {}
            local width = tonumber(ARGV[1])
            for range = 4, #ARGV, 2 do
                local low, high = ARGV[range], ARGV[range + 1]
                for first = 1, #KEYS, width do
                    local last = first + width - 1
                    local selected = first
                    local smallest = redis.call('ZCOUNT', KEYS[first], low, high)
                    for i = first + 1, last do
                        if smallest == 0 then break end
                        local size = redis.call('ZCOUNT', KEYS[i], low, high)
                        if size < smallest then selected = i; smallest = size end
                    end
                    if smallest > 0 then
                        local window = redis.call('ZRANGEBYSCORE', KEYS[selected], low, high)
                        for _, bucket in ipairs(window) do
                            local matches = true
                            for i = first, last do
                                if i ~= selected and not redis.call('ZSCORE', KEYS[i], bucket) then
                                    matches = false
                                    break
                                end
                            end
                            if matches and not seen[bucket] then
                                seen[bucket] = true
                                local manifest = ARGV[2] .. bucket
                                if redis.call('HGET', manifest, 'index') == ARGV[3] then
                                    local descriptor = redis.call('HGET', manifest, 'descriptor')
                                    if descriptor then result[#result + 1] = descriptor end
                                end
                            end
                        end
                    end
                end
            end
            return result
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
    private final CacheValueSerializerPort serializer;
    private final byte[] fenceKey;
    private final byte[] revisionKey;

    ValkeyExactCubeStore(ValkeyCacheBackendAdapter backend, RedisCommands<byte[], byte[]> commands,
                         CacheValueSerializerPort serializer, String fenceKey, String revisionKey) {
        this.backend = backend;
        this.commands = commands;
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
        var rangesByStart = new TreeMap<Long, CubeInterval>();
        var args = new ArrayList<byte[]>();
        args.add(bytes(Integer.toString(Math.max(1, grain.size()))));
        args.add(bytes(MANIFEST));
        args.add(bytes(index));
        for (var interval : intervals) {
            rangesByStart.put(interval.start(), interval);
            // Scores are doubles. Widen by the rounding unit and check exact endpoints below.
            double start = interval.start(), end = interval.end();
            args.add(bytes(Double.toString(start - Math.max(1, Math.ulp(start)))));
            args.add(bytes(Double.toString(end + Math.max(1, Math.ulp(end)))));
        }
        var keys = new ArrayList<byte[]>();
        for (CubeMeasure measure : CubeMeasure.values()) {
            if (!measures.contains(measure)) continue;
            if (grain.isEmpty()) keys.add(posting(index, measure, ""));
            else grain.forEach(column -> keys.add(posting(index, measure, column)));
        }
        List<byte[]> descriptors = commands.eval(CANDIDATES, ScriptOutputType.MULTI,
                keys.toArray(byte[][]::new), args.toArray(byte[][]::new));
        var manifests = new LinkedHashSet<ExactCubeFragment>();
        for (byte[] descriptor : descriptors) {
            var fragment = parseManifest(population, descriptor);
            if (fragment == null || !fragment.grain().containsAll(grain)) continue;
            var range = rangesByStart.floorEntry(fragment.interval().start());
            if (range != null && range.getValue().contains(fragment.interval())) manifests.add(fragment);
        }
        return List.copyOf(manifests);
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
    public boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation,
                               CubePopulation population, CubeInterval interval, List<String> grain, String averageAlias,
                               String sourceCertificate) {
        QueryCancellation.requireCurrentActive();
        if (!CacheKeyConstants.isBucketKey(key)) throw new IllegalArgumentException("expected an ordinary bucket key");
        if (ttl.toMillis() <= 0) throw new IllegalArgumentException("bucket TTL must be positive");
        byte[] payload = serializer.serialize(frame);
        int expanded = ByteBuffer.wrap(payload).getInt();
        var manifest = new ExactCubeFragment(generation + "/" + UUID.randomUUID(), population, interval, grain,
                EnumSet.allOf(CubeMeasure.class), frame.rowCount(), payload.length, expanded, digest(payload),
                key, averageAlias, sourceCertificate);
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
                fragment.averageAlias(), fragment.sourceCertificate());
    }

    private static ExactCubeFragment parseManifest(CubePopulation population, byte[] descriptor) {
        String[] fields = new String(descriptor, StandardCharsets.UTF_8).split("[|]", -1);
        if (fields.length != 12 || !fields[8].matches("[a-f0-9]{64}")
                || !CacheKeyConstants.isBucketKey(fields[9])) return null;
        try {
            UUID.fromString(fields[0].substring(fields[0].lastIndexOf('/') + 1));
            var measures = EnumSet.noneOf(CubeMeasure.class);
            for (String measure : fields[4].split(",")) measures.add(CubeMeasure.valueOf(measure));
            List<String> grain = fields[3].isEmpty() ? List.of() : List.of(fields[3].split(","));
            return new ExactCubeFragment(fields[0], population,
                    new CubeInterval(Long.parseLong(fields[1]), Long.parseLong(fields[2])), grain, measures,
                    Integer.parseInt(fields[5]), Integer.parseInt(fields[6]), Integer.parseInt(fields[7]), fields[8], fields[9], fields[10], fields[11]);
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
