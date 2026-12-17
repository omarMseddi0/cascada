package com.cascada.cache.infra.cache;

import com.cascada.cache.infra.serialization.PortableFrameSerializer;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import io.lettuce.core.RedisClient;
import io.lettuce.core.codec.ByteArrayCodec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
class ValkeyExactCubeIndexIntegrationTest {
    @RegisterExtension final ValkeyTestDatabase valkey = new ValkeyTestDatabase();

    @Test void indexesAndReadsTheSameOrdinaryBucket() {
        var source = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var population = new CubePopulation(source, "ts", "", "amount");
        var range = new CubeInterval(0, 86400);
        var measure = Set.of(CubeMeasure.SUM);
        var ttl = Duration.ofMinutes(5);
        var state = ResultFrame.builder().column("cube_rows", ColumnType.LONG)
                .column("cube_sum", ColumnType.LONG).row(1L, 2L).build();
        var backend = valkey.cache(new PortableFrameSerializer());
        var store = backend.exactCubeStore();
        String fence = backend.warmingGeneration().orElseThrow();
        String common = "QC:V4:B86400:common:0";
        String rare = "QC:V4:B86400:rare:0";
        assertThat(store.storeBucket(common, state, ttl, fence, population, range, List.of("region", "device"), "mean")).isTrue();
        assertThat(store.storeBucket(rare, state, ttl, fence, population, range, List.of("region", "store"), "mean")).isTrue();
        var client = RedisClient.create(valkey.uri());
        try (var connection = client.connect()) {
            var commands = connection.sync();
            assertThat(commands.keys("QC:V4:B*")).containsExactlyInAnyOrder(common, rare);
            assertThat(commands.keys("QC:V4:exact:v1:frame:*")).isEmpty();
            long keysBefore = calls(commands.info("commandstats"), "keys");
            long scansBefore = calls(commands.info("commandstats"), "scan");
            var shortlist = store.candidates(population, range, List.of("region", "store"), measure);
            assertThat(shortlist).singleElement().satisfies(fragment -> assertThat(fragment.bucketKey()).isEqualTo(rare));
            store.visitBuckets(shortlist, (index, result) -> assertThat(result).hasValueSatisfying(
                    frame -> assertThat(frame.longAt(0, 1)).isEqualTo(2)));
            assertThat(store.candidates(population, range, List.of("region"), measure)).hasSize(2);
            assertThat(store.candidates(population, range, List.of("unknown"), measure)).isEmpty();
            assertThat(calls(commands.info("commandstats"), "keys")).isEqualTo(keysBefore);
            assertThat(calls(commands.info("commandstats"), "scan")).isEqualTo(scansBefore);
            assertThat(store.isPublished(common)).isTrue();
            commands.del(ValkeyExactCubeStore.PREFIX + "manifest:" + common);
            assertThat(store.isPublished(common)).isFalse();
            assertThat(store.isPublished(rare)).isTrue();
            commands.keys(ValkeyExactCubeStore.PREFIX + "*:bucket-postings:*").forEach(key -> commands.zrem(key, rare));
            assertThat(store.isPublished(rare)).isFalse();
            assertThat(backend.existsForKeys(List.of(common, rare))).containsExactly(true, true);
        } finally {
            client.shutdown();
        }
    }

    @Test void lookupRetiresExpiredMembersOfSharedPostings() {
        var source = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var population = new CubePopulation(source, "ts", "", "amount");
        var cache = valkey.cache(new PortableFrameSerializer());
        var store = cache.exactCubeStore();
        var interval = new CubeInterval(0, 86400);
        var grain = List.of("region");
        var state = ResultFrame.builder().column("value", ColumnType.LONG).row(1L).build();
        String expired = "QC:V4:B86400:expired:0";
        String live = "QC:V4:B86400:live:0";
        for (var key : List.of(expired, live)) {
            assertThat(store.storeBucket(key, state, Duration.ofMinutes(5), cache.warmingGeneration().orElseThrow(),
                    population, interval, grain, "mean")).isTrue();
        }
        try (var client = RedisClient.create(valkey.uri()); var connection = client.connect()) {
            var commands = connection.sync();
            valkey.expireBucket(expired);
            commands.pexpireat(ValkeyExactCubeStore.PREFIX + "manifest:" + expired, 1L);
            var shared = commands.keys(ValkeyExactCubeStore.PREFIX + "*:bucket-postings:*");
            assertThat(shared).hasSize(4);
            assertThat(store.candidates(population, interval, grain, Set.of(CubeMeasure.SUM, CubeMeasure.COUNT)))
                    .extracting(ExactCubeFragment::bucketKey).containsExactly(live);
            for (String key : shared) assertThat(commands.zrange(key, 0, -1)).containsExactly(live);
        }
    }

    @Test void looksUpDisjointTimeRangesWithNativeValkeyReads() {
        var source = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var population = new CubePopulation(source, "ts", "", "amount");
        var backend = valkey.cache(new PortableFrameSerializer());
        var store = backend.exactCubeStore();
        String generation = backend.warmingGeneration().orElseThrow();
        var grain = List.of("region", "device");
        var frame = ResultFrame.builder().column("cube_sum", ColumnType.LONG).row(2L).build();
        for (long day = 0; day < 3; day++) {
            long start = day * 86400L;
            assertThat(store.storeBucket("QC:V4:B86400:family:" + start, frame, Duration.ofMinutes(5),
                    generation, population, new CubeInterval(start, start + 86400L), grain, "mean")).isTrue();
        }

        var client = RedisClient.create(valkey.uri());
        try (var connection = client.connect()) {
            var commands = connection.sync();
            String before = commands.info("commandstats");
            var first = new CubeInterval(0, 86400);
            var last = new CubeInterval(172800, 259200);
            assertThat(store.candidates(population, List.of(first, last), grain, Set.of(CubeMeasure.SUM)))
                    .extracting(ExactCubeFragment::interval).containsExactly(first, last);
            String after = commands.info("commandstats");
            assertThat(calls(after, "eval")).isEqualTo(calls(before, "eval"));
            assertThat(calls(after, "zcount")).isEqualTo(calls(before, "zcount") + 4);
            assertThat(calls(after, "zrangebyscore")).isEqualTo(calls(before, "zrangebyscore") + 2);
            assertThat(calls(after, "hmget")).isGreaterThan(calls(before, "hmget"));
        } finally {
            client.shutdown();
        }
    }

    @Test void rejectsSameLengthTamperingAndDoesNotDeleteTheReplacementValue() {
        var source = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var population = new CubePopulation(source, "ts", "", "amount");
        var interval = new CubeInterval(0, 86400);
        var measures = Set.of(CubeMeasure.SUM);
        var backend = valkey.cache(new PortableFrameSerializer());
        var store = backend.exactCubeStore();
        String rawKey = "QC:V4:B86400:tampered:0";
        var frame = ResultFrame.builder().column("cube_sum", ColumnType.LONG).row(2L).build();
        assertThat(store.storeBucket(rawKey, frame, Duration.ofMinutes(5), backend.warmingGeneration().orElseThrow(),
                population, interval, List.of("region"), "mean")).isTrue();
        var selected = store.candidates(population, interval, List.of("region"), measures);
        assertThat(selected).hasSize(1);

        var client = RedisClient.create(valkey.uri());
        try (var connection = client.connect(ByteArrayCodec.INSTANCE)) {
            var commands = connection.sync();
            byte[] key = rawKey.getBytes(StandardCharsets.UTF_8);
            byte[] changed = commands.get(key).clone();
            changed[changed.length - 1] ^= 1;
            assertThat(changed).hasSize(selected.getFirst().compressedBytes());
            commands.set(key, changed);
            store.visitBuckets(selected, (index, result) -> assertThat(result).isEmpty());
            assertThat(store.candidates(population, interval, List.of("region"), measures)).isEmpty();
            assertThat(commands.get(key)).containsExactly(changed);
        } finally {
            client.shutdown();
        }
    }

    @Test void keepsANearMatchOutOfEachIndependentProvenanceBoundary() {
        var exact = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var wrongSources = List.of(
                new ExactCubeSource("facts", "table", "schema", "semantics", "other-policy", Map.of(), true),
                new ExactCubeSource("facts", "recreated-table", "schema", "semantics", "policy", Map.of(), true),
                new ExactCubeSource("facts", "table", "other-schema", "semantics", "policy", Map.of(), true),
                new ExactCubeSource("facts", "table", "schema", "other-semantics", "policy", Map.of(), true));
        var interval = new CubeInterval(0, 86400);
        var grain = List.of("region");
        var measures = Set.of(CubeMeasure.SUM);
        var backend = valkey.cache(new PortableFrameSerializer());
        var store = backend.exactCubeStore();
        var wanted = new CubePopulation(exact, "ts", "", "amount");
        var nearMatches = new java.util.ArrayList<CubePopulation>();
        wrongSources.forEach(source -> nearMatches.add(new CubePopulation(source, "ts", "", "amount")));
        nearMatches.add(new CubePopulation(exact, "ts", "region IS NULL", "amount"));
        nearMatches.add(new CubePopulation(exact, "ts", "", "other_amount"));
        String generation = backend.warmingGeneration().orElseThrow();
        var frame = ResultFrame.builder().column("cube_sum", ColumnType.LONG).row(2L).build();
        for (int i = 0; i < nearMatches.size(); i++) {
            assertThat(store.storeBucket("QC:V4:B86400:near" + i + ":0", frame, Duration.ofMinutes(5),
                    generation, nearMatches.get(i), interval, grain, "mean")).isTrue();
        }
        assertThat(store.candidates(wanted, interval, grain, measures)).isEmpty();

        String wantedKey = "QC:V4:B86400:wanted:0";
        assertThat(store.storeBucket(wantedKey, frame, Duration.ofMinutes(5), generation,
                wanted, interval, grain, "mean")).isTrue();
        assertThat(store.candidates(wanted, interval, grain, measures))
                .extracting(ExactCubeFragment::bucketKey).containsExactly(wantedKey);
    }

    @Test void scopedFlushPreservesUnaffectedBucketPostings() {
        var source = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var population = new CubePopulation(source, "ts", "", "amount");
        var backend = valkey.cache(new PortableFrameSerializer());
        var store = backend.exactCubeStore();
        var fence = backend.warmingGeneration().orElseThrow();
        var frame = ResultFrame.builder().column("cube_sum", ColumnType.LONG).row(2L).build();
        var ttl = Duration.ofMinutes(5);
        var grain = List.of("region");
        String preserved = "QC:V4:B86400:review:86400";
        assertThat(store.storeBucket("QC:V4:B86400:review:0", frame, ttl, fence,
                population, new CubeInterval(0, 86400), grain, "mean")).isTrue();
        assertThat(store.storeBucket(preserved, frame, ttl, fence,
                population, new CubeInterval(86400, 172800), grain, "mean")).isTrue();
        var measure = Set.of(CubeMeasure.SUM);
        var range = new CubeInterval(86400, 172800);
        assertThat(store.candidates(population, range, grain, measure)).hasSize(1);
        assertThat(backend.flush(com.cascada.cache.domain.models.admin.CacheScope.forBuckets(86400, Set.of(0L))))
                .isEqualTo(1);
        var payload = backend.existsForKeys(List.of(preserved));
        var shortlist = store.candidates(population, range, grain, measure);
        assertThat(payload).containsExactly(true);
        assertThat(shortlist).extracting(ExactCubeFragment::bucketKey).containsExactly(preserved);
    }

    @Test void refreshReplacesThePostingForAnOrdinaryBucket() {
        var source = new ExactCubeSource("facts", "table", "schema", "semantics", "policy", Map.of(), true);
        var population = new CubePopulation(source, "ts", "", "amount");
        var backend = valkey.cache(new PortableFrameSerializer());
        var store = backend.exactCubeStore();
        var fence = backend.warmingGeneration().orElseThrow();
        var range = new CubeInterval(0, 86400);
        var ttl = Duration.ofMinutes(5);
        var grain = List.of("region");
        String key = "QC:V4:B86400:review:0";
        for (long value = 1; value <= 5; value++) {
            var frame = ResultFrame.builder().column("cube_sum", ColumnType.LONG).row(value).build();
            assertThat(store.storeBucket(key, frame, ttl, fence, population, range, grain, "mean")).isTrue();
        }
        var shortlist = store.candidates(population, range, grain, Set.of(CubeMeasure.SUM));
        var present = new java.util.ArrayList<Integer>();
        store.visitBuckets(shortlist, (i, payload) -> { if (payload.isPresent()) present.add(i); });
        assertThat(shortlist).hasSize(1);
        assertThat(present).hasSize(1);
    }

    private static long calls(String info, String command) {
        String prefix = "cmdstat_" + command + ":calls=";
        return info.lines().filter(line -> line.startsWith(prefix)).findFirst()
                .map(line -> Long.parseLong(line.substring(prefix.length(), line.indexOf(','))))
                .orElse(0L);
    }
}
