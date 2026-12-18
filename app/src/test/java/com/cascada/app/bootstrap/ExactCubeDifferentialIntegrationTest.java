package com.cascada.app.bootstrap;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cube.CubeColumns;
import com.cascada.cache.infra.cache.ValkeyCacheBackendAdapter;
import com.cascada.cache.domain.ports.out.ExactCubeStorePort;
import com.cascada.cache.domain.services.query.CachedQueryOperations;
import com.cascada.cache.domain.services.query.ExecuteLogicalQueryService;
import com.cascada.cache.domain.services.cube.ExactCubeExecution;
import com.cascada.cache.domain.services.cube.BucketSourceResolver;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.query.CompositeArithmetic;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.sql.infra.calcite.ExactCubeSqlAdapter;
import java.time.Clock;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import com.cascada.app.infra.configs.CascadaEngineFactory;
import com.cascada.app.infra.execution.LazyQueryExecutor;
import com.cascada.app.app.http.QueryHttpServer;
import com.cascada.app.app.encoding.QueryResponseEncoder;
import com.cascada.app.app.models.ServerSettings;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.models.TableSettings;
import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.sql.infra.calcite.CalciteCanonicalObjectFactory;
import com.cascada.sql.infra.calcite.LogicalToPhysicalSqlTranslator;
import com.cascada.sql.infra.configs.TableCatalog;
import com.cascada.sql.infra.configs.models.RegisteredTable;
import java.util.Set;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.spark.infra.spark.SparkDeltaQueryExecutor;
import java.nio.file.Path;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.SparkThrowable;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static com.cascada.app.infra.configs.EngineBackendFixture.backendOf;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the production logical-entry composition root with independent ordinary Spark SQL. */
@EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
@EnabledIfSystemProperty(named = "cascada.spark.integration", matches = "true")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.MethodName.class)
class ExactCubeDifferentialIntegrationTest {
    private static final long DAY = 86_400L;
    private static final String SCOPE = "qualification";
    private static final long SEED = Long.getLong("cascada.exact.fixture.seed", 147_811L);
    private static final String SOURCE = "fact_data";
    private static final int HIGH = 9;
    private static final ServerSettings TEST_SERVER = new ServerSettings(0, 0, Duration.ofSeconds(60));

    @RegisterExtension final ValkeyTestDatabase valkey = new ValkeyTestDatabase();
    @TempDir static Path scratch;

    private SparkSession spark;
    private SparkDeltaQueryExecutor oracle;
    private String path;
    private TrackingExecutor tracked;
    private String fixtureSql;
    private final LongAdder sparkJobs = new LongAdder();
    private final LongAdder inputBytes = new LongAdder();

    @BeforeAll void setup() {
        spark = LocalSparkFixtures.localDeltaSession().master("local[2]").appName("exact-cube-differential")
                .config("spark.local.dir", scratch.resolve("spark").toString())
                .config("spark.sql.warehouse.dir", scratch.resolve("warehouse").toString())
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.databricks.delta.snapshotPartitions", "2")
                .config("spark.sql.shuffle.partitions", "2").getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
        spark.sparkContext().addSparkListener(new SparkListener() {
            @Override public void onJobStart(SparkListenerJobStart event) {
                sparkJobs.increment();
            }

            @Override public void onTaskEnd(SparkListenerTaskEnd event) {
                if (event.taskMetrics() != null) inputBytes.add(event.taskMetrics().inputMetrics().bytesRead());
            }
        });
        oracle = new SparkDeltaQueryExecutor(spark.newSession());
        tracked = new TrackingExecutor(new SparkDeltaQueryExecutor(spark));
        path = scratch.resolve("facts").toUri().toString();
        long generatedRows = Long.getLong("cascada.exact.fixture.rows", 64);
        fixtureSql = """
                SELECT CAST(ts AS BIGINT) AS ts, region, device, CAST(amount AS INT) AS amount
                FROM VALUES
                (0, NULL, 'x', -1), (0, 'all-null', 'x', NULL), (0, 'zero', 'x', 0),
                (518399, 'merge-winner', 'x', 20), (0, 'local-winner', 'y', 35),
                (518400, 'merge-winner', 'y', 51), (518400, 'all-null', 'y', NULL),
                (777599, NULL, 'x', 0), (777600, 'outside', 'x', 900),
                (777599, 'late-only', 'x', 2), (777599, 'late-only', 'x', 2),
                (777599, '😀', 'x', 0), (777599, '', 'x', 0)
                AS rows(ts, region, device, amount)
                UNION ALL
                SELECT pmod(id * 7919 + %d, %d),
                       CASE WHEN %d > 10000 AND pmod(id, 10) < 8 THEN 'skew'
                            ELSE concat('r', CAST(pmod(id, 13) AS STRING)) END,
                       concat('d', CAST(pmod(id, 5) AS STRING)),
                       CASE WHEN pmod(id, 11) = 0 THEN NULL ELSE CAST(pmod(id, 101) - 50 AS INT) END
                FROM range(0, %d)
                """.formatted(SEED, HIGH * DAY, generatedRows, generatedRows);
        spark.sql(fixtureSql).write().format("delta").partitionBy("device").save(path);
    }

    @AfterAll void shutdown() {
        if (spark != null) spark.stop();
    }

    @Test void registeredAliasesShareBatchDataButHotViewsRemainIndependent() {
        var defaults = ApplicationSettings.defaults();
        var source = new TableSettings(SOURCE, path, Map.of("ts", "ts"), Set.of("ts"));
        var alternate = new TableSettings("sales_report", path,
                Map.of("epoch", "ts", "territory", "region", "revenue", "amount"), Set.of("epoch"));
        var settings = new ApplicationSettings(defaults.server(), defaults.warming(), List.of(source, alternate));
        String sql = "SELECT territory AS area, AVG(revenue) AS price FROM sales_report "
                + "WHERE epoch>=0 AND epoch<172800 GROUP BY territory ORDER BY area";
        String equivalent = "SELECT region AS area, AVG(amount) AS price FROM fact_data "
                + "WHERE ts>=0 AND ts<172800 GROUP BY region ORDER BY area";
        try (var engine = factory(SCOPE, true, settings)) {
            warm(engine, aggregate("AVG", "region", 0, 2, ""), 0, 2);
            tracked.calls.clear();
            var actual = engine.executeLogicalQueryUseCase().query(sql);
            check(equivalent, true, actual, "same-query-cache");
            assertThat(tracked.calls).isEmpty();
        }
        var view = new TableSettings("sales_report", path, alternate.columnMappings(), Set.of("epoch"), "HOT_VIEW");
        var viewOnly = new ApplicationSettings(defaults.server(), defaults.warming(), List.of(view));
        try (var engine = factory(SCOPE, true, viewOnly)) {
            tracked.calls.clear();
            var actual = engine.executeLogicalQueryUseCase().query(sql);
            check(equivalent, true, actual, "existing");
            assertThat(actual.servedThroughCache()).isFalse();
            assertThat(tracked.calls).hasSize(1);
        }
    }

    @Test void renamedCteAndDerivedProjectionsReuseTheSamePhysicalBuckets() {
        String filtered = "SELECT f.ts AS epoch, f.region AS market, f.device AS platform, f.amount AS revenue "
                + "FROM fact_data f WHERE f.ts >= 0 AND f.ts < 259200";
        String cte = "WITH raw_data AS (" + filtered + "), sliced AS ("
                + "SELECT market AS territory, revenue AS metric FROM raw_data WHERE platform = 'x') "
                + "SELECT territory AS area, AVG(metric) AS mean FROM sliced GROUP BY territory ORDER BY area";
        String derived = "SELECT d.market AS area, AVG(d.revenue) AS mean FROM (" + filtered
                + ") d WHERE d.platform = 'x' GROUP BY d.market ORDER BY area";
        String producer = aggregate("AVG", "region, device", 0, 3, "");
        try (var engine = factory(SCOPE, true)) {
            var entry = engine.executeLogicalQueryUseCase();
            var keys = warm(engine, producer, 0, 2);
            for (String sql : List.of(cte, derived)) {
                tracked.calls.clear();
                var result = entry.query(sql);
                check(sql, true, result, "exact-cube");
                assertThat(result.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                        .containsExactlyInAnyOrderElementsOf(keys);
                assertThat(result.exactCubeTrace().residualSql()).singleElement().asString()
                        .contains("172800", "259200", "device").doesNotContain("platform", "metric");
                assertThat(tracked.calls).hasSize(1);
            }
            warm(engine, producer, 2, 3);
            for (String sql : List.of(cte, derived, cte.replace("sliced", "variant").replace("territory", "zone"))) {
                tracked.calls.clear();
                var result = entry.query(sql);
                check(sql, true, result, "exact-cube");
                assertThat(result.exactCubeTrace().fragments()).hasSize(3);
                assertThat(tracked.calls).isEmpty();
            }
            String computed = derived.replace("f.amount AS revenue", "f.amount + 1 AS revenue");
            check(computed, true, entry.query(computed), "existing");
            String distinct = derived.replace("SELECT f.ts", "SELECT DISTINCT f.ts");
            check(distinct, true, entry.query(distinct), "existing");
        }
    }

    @Test void warmArithmeticAndLabelsMatchSparkAcrossCoverageLayouts() {
        String from = " FROM fact_data WHERE ts >= 0 AND ts < 172800";
        try (var engine = factory(SCOPE, true)) {
            var entry = engine.executeLogicalQueryUseCase();
            for (String projection : List.of(
                    "SUM(amount) AS s, 7 AS k, 1+2 AS n",
                    "MAX(amount) AS v, MIN(amount) AS V",
                    "MIN(amount) AS `a b`, MAX(amount) AS ab",
                    "SUM(amount), COUNT(amount), MIN(amount), MAX(amount)")) {
                String sql = "SELECT " + projection + from;
                var expected = oracle.execute(physical(sql));
                for (int day = 0; day < 2; day++) {
                    warm(engine, sql, day, day + 1);
                    var actual = entry.query(sql);
                    assertThat(actual.servedThroughCache()).as(sql).isTrue();
                    assertSameFrame(expected, actual.frame(), false, sql);
                }
            }
        }
    }

    @Test void cachedArithmeticRespectsSessionAndIntegralWidth() {
        String previous = spark.conf().get("spark.sql.ansi.enabled");
        var reference = spark.newSession();
        var direct = new SparkDeltaQueryExecutor(reference);
        try (var engine = factory(SCOPE, true)) {
            var entry = engine.executeLogicalQueryUseCase();
            for (String mode : List.of("false", "true")) {
                spark.conf().set("spark.sql.ansi.enabled", mode);
                reference.conf().set("spark.sql.ansi.enabled", mode);
                for (String projection : List.of("SUM(amount)/0", "MAX(amount)+2147483647", "MAX(amount)*100000000")) {
                    String sql = "SELECT " + projection + " AS v FROM fact_data WHERE ts>=0 AND ts<172800";
                    warm(engine, sql, 0, 2);
                    if (Boolean.parseBoolean(mode)) {
                        String error = sparkCondition(() -> direct.execute(physical(sql)));
                        assertThat(sparkCondition(() -> entry.query(sql))).as(sql).isEqualTo(error);
                    } else {
                        var actual = entry.query(sql);
                        assertThat(actual.servedThroughCache()).as(sql).isTrue();
                        assertSameFrame(direct.execute(physical(sql)), actual.frame(), false, sql);
                    }
                }
            }
        } finally {
            spark.conf().set("spark.sql.ansi.enabled", previous);
        }
    }

    @Test void logicalBetweenAndDecimalExportRoundTripThroughSpark() throws Exception {
        try (var engine = factory(SCOPE, true)) {
            var entry = engine.executeLogicalQueryUseCase();
            for (String predicate : List.of("ts BETWEEN 0 AND 172799", "amount BETWEEN -5 AND 5",
                    "region NOT BETWEEN 'a' AND 'z'", "ts>=0 AND ts<172800 AND NOT (amount BETWEEN 0 AND 20)")) {
                String sql = "SELECT COUNT(*) AS n FROM fact_data WHERE " + predicate;
                assertSameFrame(oracle.execute(physical(sql)), entry.query(sql).frame(), false, sql);
            }
            String sql = "SELECT CAST(0.1 AS DECIMAL(38,38)) AS v FROM fact_data WHERE ts=0 LIMIT 1";
            var frame = entry.query(sql).frame();
            var file = QueryResponseEncoder.parquet(frame);
            try {
                var read = spark.read().parquet(file.toString());
                assertThat(read.schema().fields()[0].dataType().catalogString()).isEqualTo("decimal(38,38)");
                assertThat(read.first().getDecimal(0)).isEqualByComparingTo("0.1");
            } finally {
                QueryResponseEncoder.deleteParquet(file);
            }
        }
    }

    @Test void aliasOnlyChangesSharePayloadAndKeepEveryCallersSchema() throws Exception {
        String template = "SELECT region AS r%d, AVG(amount) AS a%d FROM fact_data "
                + "WHERE ts>=0 AND ts<172800 GROUP BY region ORDER BY r%d NULLS LAST";
        String first = template.formatted(0, 0, 0);
        try (var engine = factory(SCOPE, true); var inspector = RedisClient.create(valkey.uri());
             var connection = inspector.connect(); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var entry = engine.executeLogicalQueryUseCase();
            var keys = warm(engine, first, 0, 2);
            var warmer = (com.cascada.cache.domain.services.warming.WarmingOrchestrator) engine.warmCacheUseCase();
            var hashing = new com.cascada.cache.domain.services.hashing.QueryHashGenerator();
            var hash = hashing.generateQueryHash(canonicalize(first), 300);
            var expected = oracle.execute(physical(first));
            tracked.calls.clear();
            for (int i = 1; i <= 100; i++) {
                var candidate = canonicalize(template.formatted(i, i, i));
                assertThat(hashing.generateQueryHash(candidate, 300)).isEqualTo(hash);
                assertThat(warmer.warmSinglePattern(hash, candidate, 0, 172799, false).bucketsWarmed()).isZero();
            }
            var readers = java.util.stream.IntStream.rangeClosed(1, 55).mapToObj(i ->
                    workers.submit(() -> {
                        var sql = template.formatted(i, i, i);
                        var actual = entry.query(sql);
                        assertThat(actual.exactCubeTrace().route()).isEqualTo("same-query-cache");
                        assertSameFrame(expected.project(expected.columnNames(), List.of("r" + i, "a" + i)),
                                actual.frame(), true, sql);
                        return actual.servedThroughCache();
                    })).toList();
            for (var reader : readers) assertThat(reader.get()).isTrue();
            assertThat(connection.sync().keys("QC:V4:B*")).containsExactlyInAnyOrderElementsOf(keys);
            assertThat(tracked.calls).isEmpty();
            String qualified = "SELECT f.region AS place, AVG(f.amount) AS average_price FROM fact_data f "
                    + "WHERE f.ts>=0 AND f.ts<172800 GROUP BY f.region ORDER BY place NULLS LAST";
            check(qualified, true, entry.query(qualified), "same-query-cache");
            assertThat(tracked.calls).isEmpty();
            String reverse = template.formatted(3, 3, 3).replace("NULLS LAST", "DESC NULLS FIRST LIMIT 3");
            check(reverse, true, entry.query(reverse), "same-query-cache");
        }
    }

    @Test void mixedMeasuresAndAliasesUseEveryCompatibleDayAndScanOnlyHoles() {
        String base = " FROM fact_data WHERE ts>=0 AND ts<432000 GROUP BY region";
        String query = "SELECT region AS area, SUM(amount) AS total" + base + " ORDER BY area";
        try (var engine = factory(SCOPE, true)) {
            var entry = engine.executeLogicalQueryUseCase();
            var cold = entry.query(query);
            check(query, true, cold, "existing");
            assertThat(cold.servedThroughCache()).isFalse();
            var own = warm(engine, "SELECT region, SUM(amount) AS revenue" + base, 0, 1);
            var wider = warm(engine, "SELECT region AS city, device AS kind, AVG(amount) AS price"
                    + base + ", device", 1, 3);
            var paired = warm(engine, "SELECT region, device, SUM(amount) AS s, COUNT(amount) AS n"
                    + base + ", device", 4, 5);
            tracked.calls.clear();
            var mixed = entry.query(query);
            check(query, true, mixed, "exact-cube");
            assertThat(mixed.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrder(own.getFirst(), wider.getFirst(), wider.getLast(), paired.getFirst());
            assertThat(mixed.exactCubeTrace().residualSql()).singleElement().asString()
                    .contains("259200", "345600");
            assertThat(tracked.calls).hasSize(1);
            warm(engine, "SELECT region, SUM(amount) AS revenue" + base, 3, 4);
            tracked.calls.clear();
            String average = "SELECT region, AVG(amount) AS answer" + base;
            var combined = entry.query(average);
            check(average, false, combined, "exact-cube");
            assertThat(combined.exactCubeTrace().fragments()).hasSize(5);
            assertThat(tracked.calls).isEmpty();
            var incompatible = query.replace("ts>=0", "device='x' AND ts>=0");
            var narrowed = entry.query(incompatible);
            check(incompatible, true, narrowed, "exact-cube");
            assertThat(narrowed.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrder(wider.getFirst(), wider.getLast(), paired.getFirst());
            assertThat(narrowed.exactCubeTrace().residualSql()).singleElement().asString().contains(" OR ");
        }
    }

    @Test void prefersOwnBucketAndNeverScansAcrossAnIsolatedCompatibleDay() {
        var query = aggregate("AVG", "region", 0, 5, "");
        try (var engine = factory(SCOPE, true)) {
            var own = warm(engine, query, 1, 2);
            var wider = aggregate("AVG", "region, device", 0, 5, "");
            warm(engine, wider, 1, 2);
            var island = warm(engine, wider, 3, 4);
            tracked.calls.clear();
            var cancellation = new com.cascada.cache.domain.models.cancellation.QueryCancellation();
            var caller = Thread.currentThread();
            var gapThread = new AtomicReference<Thread>();
            tracked.beforeExecute.set(() -> {
                gapThread.set(Thread.currentThread());
                assertThat(com.cascada.cache.domain.models.cancellation.QueryExecutionScope.current())
                        .contains(cancellation);
            });
            QueryResult answer;
            try (var scope = new com.cascada.cache.domain.models.cancellation.QueryExecutionScope(cancellation)) {
                answer = engine.executeLogicalQueryUseCase().query(query);
            }
            assertThat(gapThread.get()).isNotNull().isNotSameAs(caller);
            check(query, false, answer, "exact-cube");
            var trace = answer.exactCubeTrace();
            assertThat(trace.fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactly(own.getFirst(), island.getFirst());
            assertThat(trace.residualSql()).singleElement().asString().contains(" OR ");
            for (int i = 0; i < 3; i++) {
                long start = 2 * i * DAY;
                assertThat(trace.residualSql().getFirst()).contains("`ts` >= " + start, "`ts` < " + (start + DAY));
            }
            assertThat(tracked.calls).containsExactlyElementsOf(trace.residualSql());
        }
    }

    @Test void countOnlyStateCannotSupplySumOrAverage() {
        try (var engine = factory(SCOPE, true)) {
            var entry = engine.executeLogicalQueryUseCase();
            warm(engine, aggregate("COUNT", "region, device", 0, 2, ""), 0, 2);
            for (var operation : List.of("COUNT", "SUM", "AVG")) {
                String sql = aggregate(operation, "region", 0, 2, "");
                var actual = entry.query(sql);
                boolean supported = operation.equals("COUNT");
                check(sql, false, actual, supported ? "exact-cube" : "existing");
                assertThat(actual.servedThroughCache()).as(sql).isEqualTo(supported);
            }
        }
    }

    @Test void wholeWindowReuseDistinguishesPhysicalKeysFromMisleadingLabels() {
        String base = " FROM fact_data WHERE ts >= 0 AND ts < 172800";
        String producer = "SELECT device AS region, SUM(amount) AS sales" + base + " GROUP BY device";
        String renamed = "SELECT device AS kind, SUM(amount) AS money" + base + " GROUP BY device";
        String wrongKey = "SELECT device AS region, SUM(amount) AS sales" + base
                + " AND region = 'x' GROUP BY device";
        String onKey = "SELECT device AS category, SUM(amount) AS volume" + base
                + " AND device = 'x' GROUP BY device";
        try (var engine = factory(SCOPE, false)) {
            var entry = engine.executeLogicalQueryUseCase();
            check(producer, false, entry.query(producer), null);
            tracked.calls.clear();
            for (String sql : List.of(renamed, onKey)) {
                var result = entry.query(sql);
                check(sql, false, result, null);
                assertThat(result.servedThroughCache()).as(sql).isTrue();
            }
            assertThat(tracked.calls).isEmpty();
            var result = entry.query(wrongKey);
            check(wrongKey, false, result, null);
            assertThat(result.servedThroughCache()).isFalse();
            assertThat(tracked.calls).containsExactly(translated(wrongKey));
        }
    }

    @Test void wholeWindowRollupProjectsTheRequestedOrderAndLabels() {
        String base = " FROM fact_data WHERE ts >= 0 AND ts < 172800";
        String producer = "SELECT device AS kind, region AS city, SUM(amount) AS revenue" + base
                + " GROUP BY device, region";
        String consumer = "SELECT SUM(amount) AS total, region AS place" + base + " GROUP BY region";
        try (var engine = factory(SCOPE, false)) {
            var entry = engine.executeLogicalQueryUseCase();
            check(producer, false, entry.query(producer), null);
            tracked.calls.clear();
            var actual = entry.query(consumer);
            check(consumer, false, actual, null);
            assertThat(actual.servedThroughCache()).isTrue();
            assertThat(tracked.calls).isEmpty();
        }
    }

    @Test void qualifiesThreeHundredDistinctSqlOperatorCompositions() {
        qualifySqlCompositions(CubeQualificationSql.reusable(SOURCE), CubeQualificationSql.outsideCube(SOURCE));
    }

    @Test void qualifiesAdditionalCubeBackedSqlCompositions() {
        var base = CubeQualificationSql.reusable(SOURCE);
        var additional = CubeQualificationSql.additionalReusable(SOURCE);
        assertThat(additional).doesNotContainAnyElementsOf(base);
        assertThat((base.size() + additional.size()) * CubeQualificationSql.consumers(SOURCE).size())
                .isEqualTo(300);
        qualifySqlCompositions(additional, List.of());
    }

    private void qualifySqlCompositions(List<String> reusable, List<String> outside) {
        var consumers = CubeQualificationSql.consumers(SOURCE);
        var statements = new java.util.LinkedHashSet<String>();
        var failures = new ArrayList<Throwable>();
        int[] passed = new int[2];
        try (var factory = factory(SCOPE, true)) {
            var entry = factory.executeLogicalQueryUseCase();
            warm(factory, aggregate("AVG", "region, device", 0, HIGH, ""), 0, HIGH);
            for (int route = 0; route < passed.length; route++) {
                var producers = route == 0 ? reusable : outside;
                String expectedRoute = route == 0 ? "exact-cube" : "existing";
                for (String producer : producers) {
                    for (String consumer : consumers) {
                        String sql = "WITH cube_input AS (" + producer + ") " + consumer;
                        assertThat(statements.add(sql)).as(sql).isTrue();
                        tracked.calls.clear();
                        try {
                            var result = entry.query(sql);
                            check(sql, consumer.contains("LIMIT 5 OFFSET 1"), result, expectedRoute);
                            if (route == 0) {
                                assertThat(result.exactCubeTrace().fragments()).isNotEmpty();
                                assertThat(result.exactCubeTrace().residualSql()).isEmpty();
                                assertThat(tracked.calls).containsExactly(result.exactCubeTrace().outerSql());
                            }
                            passed[route]++;
                        } catch (Exception | AssertionError failure) {
                            saveMismatch(sql, null, failure);
                            failures.add(new AssertionError(sql, failure));
                        }
                    }
                }
            }
        }
        assertThat(statements).hasSize((reusable.size() + outside.size()) * consumers.size());
        System.out.printf("CUBE_SQL_CORPUS distinct=%d reused=%d declined=%d failed=%d%n",
                statements.size(), passed[0], passed[1], failures.size());
        if (!failures.isEmpty()) {
            var summary = new AssertionError(failures.size() + " SQL qualification failures");
            failures.forEach(summary::addSuppressed);
            throw summary;
        }
    }

    @Test void adversarialSqlAcrossColdPartialAndFullValkeyLayouts() {
        String originalPath = path;
        String originalFixture = fixtureSql;
        path = scratch.resolve("adversarial-facts").toUri().toString();
        fixtureSql = """
                WITH samples AS (
                    SELECT pmod(id * 13 + %d, 12) AS day_no, id,
                           CASE pmod(id, 11)
                             WHEN 0 THEN NULL WHEN 1 THEN 'NULL' WHEN 2 THEN ''
                             WHEN 3 THEN '😀' WHEN 4 THEN '' WHEN 5 THEN 'é'
                             WHEN 6 THEN concat('e', chr(769)) ELSE concat('r', pmod(id, 17))
                           END AS region,
                           CASE pmod(id DIV 12, 4) WHEN 0 THEN 'x' WHEN 1 THEN 'y'
                                WHEN 2 THEN NULL ELSE '' END AS device,
                           CASE pmod(id DIV 12, 8) WHEN 0 THEN NULL WHEN 1 THEN -2147483648
                                WHEN 2 THEN 2147483647 WHEN 3 THEN 0 ELSE CAST(pmod(id, 127) - 63 AS INT)
                           END AS amount
                    FROM range(720)
                ), facts AS (
                    SELECT day_no * 86400L + pmod(id, 7) AS ts, region, device, amount,
                           pmod(id, 7) AS shop, pmod(id, 3) AS market
                    FROM samples WHERE day_no NOT IN (3, 9)
                )
                SELECT * FROM facts UNION ALL SELECT * FROM facts WHERE pmod(ts, 3) = 0
                """.formatted(SEED);
        spark.sql(fixtureSql).write().format("delta").save(path);
        var cases = CubeAdversarialSql.cases(SOURCE, DAY);
        assertThat(cases).hasSize(256);
        var expected = new HashMap<String, ResultFrame>();
        var failures = new ArrayList<AssertionError>();
        var passed = new LinkedHashMap<String, Integer>();

        try (var factory = factory(SCOPE, true)) {
            var entry = factory.executeLogicalQueryUseCase();
            for (String layout : List.of("cold", "partial", "full")) {
                if (layout.equals("partial")) {
                    warm(factory, aggregate("AVG", "region, device, shop", 0, 5, ""), 0, 5);
                    warm(factory, aggregate("AVG", "region, device, shop, market", 7, 12, ""), 7, 12);
                } else if (layout.equals("full")) {
                    warm(factory, aggregate("AVG", "region, device, market", 5, 7, ""), 5, 7);
                }
                int verified = 0;
                for (var test : cases.entrySet()) {
                    String sql = test.getKey();
                    tracked.calls.clear();
                    QueryResult actual = null;
                    try {
                        var sparkResult = expected.computeIfAbsent(sql, statement -> oracle.execute(physical(statement)));
                        actual = entry.query(sql);
                        String route = layout.equals("cold") ? "existing" : "exact-cube";
                        assertThat(actual.exactCubeTrace().route()).isEqualTo(route);
                        assertSameFrame(sparkResult, actual.frame(), test.getValue(), layout + " " + sql);
                        if (!layout.equals("cold")) {
                            var trace = actual.exactCubeTrace();

                            assertThat(trace.fragments()).isNotEmpty();
                            if (layout.equals("partial")) {
                                assertThat(trace.residualSql()).singleElement().asString()
                                        .contains("`ts` >= 432000", "`ts` < 604800");
                            } else {
                                assertThat(trace.residualSql()).isEmpty();
                            }
                            var statements = new ArrayList<>(trace.residualSql());
                            if (trace.outerSql() != null) statements.add(trace.outerSql());
                            assertThat(tracked.calls).containsExactlyElementsOf(statements);
                        }
                        verified++;
                    } catch (Exception | AssertionError failure) {
                        saveMismatch(sql, actual, new AssertionError("layout=" + layout + " " + failure, failure));
                        failures.add(new AssertionError(layout + " " + sql, failure));
                    }
                }
                passed.put(layout, verified);
            }
        } finally {
            path = originalPath;
            fixtureSql = originalFixture;
        }
        System.out.printf("ADVERSARIAL_SQL seed=%d distinct=%d passed=%s failures=%d%n",
                SEED, cases.size(), passed, failures.size());
        if (!failures.isEmpty()) {
            var summary = new AssertionError(failures.size() + " adversarial comparisons failed");
            failures.forEach(summary::addSuppressed);
            throw summary;
        }
    }

    @Test void warmingRepairsAnEvictedManifestWithoutLosingTheOrdinaryKey() {
        String producer = aggregate("AVG", "region, device", 0, 1, "");
        try (var engine = factory(SCOPE, true); var inspector = RedisClient.create(valkey.uri());
             var connection = inspector.connect()) {
            var keys = warm(engine, producer, 0, 1);
            var commands = connection.sync();
            var manifest = "QC:V4:exact:v2:manifest:" + keys.getFirst();
            assertThat(commands.del(manifest)).isOne();
            assertThat(commands.exists(keys.getFirst())).isOne();
            assertThat(warm(engine, producer, 0, 1)).isEqualTo(keys);
            assertThat(commands.exists(manifest)).isOne();
            String consumer = aggregate("AVG", "region", 0, 1, "");
            tracked.calls.clear();
            check(consumer, false, engine.executeLogicalQueryUseCase().query(consumer), "exact-cube");
            assertThat(tracked.calls).isEmpty();
        }
    }

    @Test void usesTheOriginalAverageBucketForBothOrdinaryAndNestedSql() {
        String producer = aggregate("AVG", "region, device", 0, HIGH, "");
        String consumer = "WITH sliced AS (" + aggregate("AVG", "region", 0, HIGH, " AND device = 'x'")
                + ") SELECT region, value FROM sliced ORDER BY region NULLS FIRST";
        try (var factory = factory(SCOPE, true); var inspector = RedisClient.create(valkey.uri());
             var connection = inspector.connect()) {
            var entry = factory.executeLogicalQueryUseCase();
            tracked.calls.clear();
            check(producer, false, entry.query(producer), "existing");
            var commands = connection.sync();
            assertThat(commands.keys("QC:V4:exact:v1:frame:*")).isEmpty();
            var keys = warm(factory, producer, 0, HIGH);
            assertThat(commands.keys("QC:V4:B*")).containsExactlyInAnyOrderElementsOf(keys);
            tracked.calls.clear();
            long checksBefore = tracked.sourceChecks.sum();
            var direct = entry.query(producer);
            check(producer, false, direct, "same-query-cache");
            assertThat(direct.servedThroughCache()).isTrue();
            assertThat(tracked.sourceChecks.sum()).isEqualTo(checksBefore + 1);
            assertThat(tracked.calls).isEmpty();

            var result = entry.query(consumer);
            assertThat(tracked.sourceChecks.sum()).isEqualTo(checksBefore + 2);
            check(consumer, true, result, "exact-cube");
            assertThat(result.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrderElementsOf(keys);
            assertThat(result.exactCubeTrace().residualSql()).isEmpty();
            assertThat(tracked.calls).containsExactly(result.exactCubeTrace().outerSql());
            assertThat(commands.keys("QC:V4:B*")).containsExactlyInAnyOrderElementsOf(keys);
            assertThat(commands.keys("QC:V4:exact:v1:frame:*")).isEmpty();

            var normal = factory(SCOPE, false);
            try (normal) {
                tracked.calls.clear();
                long beforeColdRead = tracked.sourceChecks.sum();
                check(producer, false, normal.executeLogicalQueryUseCase().query(producer), null);
                assertThat(tracked.calls).containsExactly(translated(producer));
                assertThat(tracked.sourceChecks.sum()).isEqualTo(beforeColdRead);
            }
        }
    }

    @Test void incompleteSameQueryCoverageStillComposesUsingAnotherShape() {
        String query = aggregate("AVG", "region", 0, 2, "");
        try (var factory = factory(SCOPE, true)) {
            String directBucket = warm(factory, query, 0, 1).getFirst();
            String otherShape = warm(factory, aggregate("AVG", "region, device", 0, 2, ""), 1, 2).getFirst();

            tracked.calls.clear();
            long checksBefore = tracked.sourceChecks.sum();
            var result = factory.executeLogicalQueryUseCase().query(query);
            check(query, false, result, "exact-cube");
            assertThat(result.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrder(directBucket, otherShape);
            assertThat(result.exactCubeTrace().residualSql()).isEmpty();
            assertThat(tracked.sourceChecks.sum()).isEqualTo(checksBefore + 1);
            assertThat(tracked.calls).isEmpty();
        }
    }

    @Test void headAndTailUseOrdinarySparkAlongsideFilteredCrossShapeBuckets() {
        String originalPath = path;
        path = scratch.resolve("head-tail-facts").toUri().toString();
        try {
            spark.sql("""
                    SELECT pmod(id, 7) * 86400L + pmod(id DIV 7, 32) AS ts,
                           concat('region-', pmod(id, 13)) AS region,
                           CASE WHEN pmod(id, 11) = 0 THEN NULL ELSE pmod(id DIV 7, 8) END AS shop,
                           CASE pmod(id, 3) WHEN 0 THEN 'x' ELSE 'y' END AS device,
                           CASE WHEN pmod(id, 17) = 0 THEN NULL ELSE CAST(pmod(id, 41) - 20 AS INT) END AS amount
                    FROM range(2240)
                    """).write().format("delta").save(path);
            long end = 6 * DAY + 20;
            String bounds = " FROM " + SOURCE + " WHERE ts >= 12 AND ts < " + end + " AND ";
            try (var factory = factory(SCOPE, true)) {
                var beforeGap = warm(factory, aggregate("AVG", "region, shop", 0, 3, ""), 0, 3);
                var afterGap = warm(factory, aggregate("AVG", "region, shop, device", 4, 7, ""), 4, 7);
                var wrong = warm(factory, aggregate("AVG", "region, device", 3, 4, ""), 3, 4);
                var selected = new ArrayList<>(beforeGap.subList(1, 3));
                selected.addAll(afterGap.subList(0, 2));
                var entry = factory.executeLogicalQueryUseCase();
                var predicates = List.of("2 <= shop AND shop < 5", "shop = 3", "shop <> 3",
                        "shop <= 2", "shop > 4", "shop IS NULL", "shop IS NOT NULL");
                for (String filter : predicates) {
                    String sql = "SELECT region, AVG(amount) AS value" + bounds + filter + " GROUP BY region";
                    tracked.calls.clear();
                    var result = entry.query(sql);
                    check(sql, false, result, "exact-cube");
                    var trace = result.exactCubeTrace();
                    assertThat(trace.fragments()).extracting(ExactCubeFragment::bucketKey)
                            .containsExactlyInAnyOrderElementsOf(selected).doesNotContainAnyElementsOf(wrong);
                    assertThat(trace.residualSql()).singleElement().asString().contains(" OR ");
                    long[][] expectedGaps = {{12, DAY}, {3 * DAY, 4 * DAY}, {6 * DAY, end}};
                    for (int i = 0; i < expectedGaps.length; i++) {
                        assertThat(trace.residualSql().getFirst()).contains(
                                "`ts` >= " + expectedGaps[i][0], "`ts` < " + expectedGaps[i][1]);
                        for (String predicate : filter.split(" AND ")) {
                            assertThat(trace.residualSql().getFirst()).contains(predicate);
                        }
                    }
                    assertThat(tracked.calls).containsExactlyElementsOf(trace.residualSql());
                }

                String disjunction = "SELECT region, AVG(amount) AS value" + bounds
                        + "(shop = 3 OR shop IS NULL) GROUP BY region";
                tracked.calls.clear();
                var declined = entry.query(disjunction);
                check(disjunction, false, declined, "existing");
                assertThat(declined.exactCubeTrace().fragments()).isEmpty();
                assertThat(tracked.calls).hasSize(1);
                System.out.println("HEAD_TAIL_REUSE cases=7 cached=4 spark=head+gap+tail unsafeOr=declined");
            }
        } finally {
            path = originalPath;
        }
    }

    @Test void rawProjectionsDeclineEvenWhenACacheContainsANearMatch() {
        String bounds = " FROM " + SOURCE + " WHERE ts >= 0 AND ts < " + HIGH * DAY;
        String sql = "SELECT region, amount" + bounds;
        try (var factory = factory(SCOPE, true)) {
            warm(factory, aggregate("AVG", "region, device", 0, 1, ""), 0, 1);
            var canonical = canonicalize(sql);
            var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator()
                    .generateQueryHash(canonical, 300);
            var warmer = (com.cascada.cache.domain.services.warming.WarmingOrchestrator) factory.warmCacheUseCase();
            assertThat(warmer.warmSinglePattern(hash, canonical, 0, HIGH * DAY - 1, false).bucketsWarmed()).isZero();

            var backend = backendOf(factory);
            var fake = ResultFrame.builder().column("region", ColumnType.STRING).column("amount", ColumnType.LONG)
                    .row("partial-only", 7L).build();
            for (long day = 0; day < HIGH; day++) {
                backend.store(com.cascada.cache.domain.models.key.CacheKeyFactory.buildBucketKey(hash, day * DAY, DAY),
                        fake, ApplicationSettings.defaults().warming().lookback());
            }

            var queries = List.of(sql, "SELECT region" + bounds, "SELECT region, device, amount" + bounds,
                    sql + " AND device = 'x'", "SELECT DISTINCT region, amount" + bounds,
                    sql + " ORDER BY region NULLS FIRST, amount NULLS FIRST LIMIT 4");
            for (String query : queries) {
                tracked.calls.clear();
                long checksBefore = tracked.sourceChecks.sum();
                var result = factory.executeLogicalQueryUseCase().query(query);
                check(query, query.contains("ORDER BY"), result, "existing");
                assertThat(result.servedThroughCache()).isFalse();
                assertThat(result.exactCubeTrace().reason()).isEqualTo("unproven-sql-shape");
                assertThat(tracked.sourceChecks.sum()).isEqualTo(checksBefore);
                assertThat(tracked.calls).hasSize(1);
            }
            var ordinary = factory.executeLogicalQueryUseCase().query(sql).frame();
            assertThat(ordinary.rows().stream().filter(row -> "late-only".equals(row.get("region"))
                    && Long.valueOf(2).equals(row.get("amount"))).count()).isEqualTo(2);
        }
    }

    @Test void twentyDaysCombineSameQueryBucketsTwoBroaderShapesAndDisjointSparkGaps() {
        String original = path;
        path = scratch.resolve("twenty-day-facts").toUri().toString();
        spark.sql("""
                SELECT pmod(id, 20) * 86400L AS ts,
                       CASE WHEN pmod(id, 13) = 0 THEN NULL ELSE concat('region-', pmod(id, 7)) END AS region,
                       CASE pmod(id DIV 20, 3) WHEN 0 THEN 'x' WHEN 1 THEN 'y' ELSE NULL END AS device,
                       pmod(id, 11) AS shop,
                       CASE WHEN pmod(id, 17) = 0 THEN NULL ELSE CAST(pmod(id, 31) - 15 AS INT) END AS amount
                FROM range(600)
                """).write().format("delta").save(path);
        String filter = " AND device = 'x'";
        String query = aggregate("AVG", "region", 0, 20, filter);
        try (var factory = factory(SCOPE, true)) {
            var expectedKeys = new ArrayList<>(warm(factory, query, 0, 5));
            expectedKeys.addAll(warm(factory, aggregate("AVG", "region, device", 5, 8, ""), 5, 8));
            expectedKeys.addAll(warm(factory, aggregate("AVG", "region, device", 9, 12, filter), 9, 12));
            expectedKeys.addAll(warm(factory, aggregate("AVG", "region, device, shop", 13, 16, ""), 13, 16));
            // These buckets have data for the final gap but have already aggregated away device.
            var incompatibleKeys = warm(factory, aggregate("AVG", "region, shop", 16, 20, ""), 16, 20);

            tracked.calls.clear();
            var answer = factory.executeLogicalQueryUseCase().query(query);
            check(query, false, answer, "exact-cube");
            var trace = answer.exactCubeTrace();
            assertThat(trace.fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrderElementsOf(expectedKeys)
                    .doesNotContainAnyElementsOf(incompatibleKeys);
            assertThat(trace.residualSql()).singleElement().asString().contains(" OR ");
            long[][] expectedGaps = {{8, 9}, {12, 13}, {16, 20}};
            for (int i = 0; i < expectedGaps.length; i++) {
                assertThat(trace.residualSql().getFirst()).contains("SUM(`amount`)", "COUNT(`amount`)",
                        "`ts` >= " + expectedGaps[i][0] * DAY, "`ts` < " + expectedGaps[i][1] * DAY,
                        "device = 'x'");
            }
            assertThat(tracked.calls).containsExactlyElementsOf(trace.residualSql());
            System.out.printf(java.util.Locale.ROOT,
                    "TWENTY_DAY_CUBE cachedBuckets=%d residuals=%d planningMs=%.3f%n",
                    trace.fragments().size(), trace.residualSql().size(), trace.planningNanos() / 1_000_000.0);
        } finally {
            path = original;
        }
    }

    @Test void thirtyDayTopKUsesLookbackBucketsThenOtherShapesThenOnlyTheRemainingSparkGap() {
        String original = path;
        path = scratch.resolve("thirty-day-dashboard").toUri().toString();
        spark.sql("""
                SELECT day.id * 86400L AS ts, 'x' AS device, subscriber.id AS subscriber_id,
                       pmod(subscriber.id, 3) AS shop, pmod(day.id, 2) AS market,
                       CASE WHEN subscriber.id < 10 THEN CAST(60 - subscriber.id AS INT)
                            WHEN (subscriber.id - 10) DIV 10 = day.id THEN 100 ELSE 0 END AS amount
                FROM range(30) day CROSS JOIN range(310) subscriber
                UNION ALL
                SELECT 0L, 'y', 0L, 0L, 0L, 900
                UNION ALL
                SELECT 5L * 86400L, 'y', 0L, 0L, 0L, 0 FROM range(9)
                """).write().format("delta").save(path);
        String query = aggregate("AVG", "device, subscriber_id", 0, 30, "")
                + " ORDER BY value DESC, device NULLS FIRST, subscriber_id NULLS FIRST LIMIT 10";
        try (var factory = factory(SCOPE, true)) {
            // Verify the ordinary warmer writes the fifteen most recent days for the same query hash.
            var canonical = canonicalize(query);
            var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator().generateQueryHash(canonical, 300);
            var warmer = factory.warmRecentBucketsUseCase();
            factory.recordQueryDemandUseCase().recordQuery(hash, canonical);
            assertThat(warmer.warmLookbackWindow(30 * DAY, Duration.ofDays(15)).bucketsWarmed()).isEqualTo(15);
            var sameQueryKeys = certifiedKeys(hash, 15, 30, DAY, SCOPE);
            backendOf(factory).visitKeys(sameQueryKeys, (index, bucket) ->
                    assertThat(bucket).hasValueSatisfying(frame -> assertThat(frame.rowCount()).isEqualTo(310)));

            var expectedKeys = new ArrayList<>(sameQueryKeys);
            expectedKeys.addAll(warm(factory, aggregate("AVG", "device, subscriber_id, shop", 0, 5, ""), 0, 5));
            var subscriberOnlyKeys = warm(factory, aggregate("AVG", "subscriber_id", 5, 15, ""), 5, 15);

            // The best global x group is never in a daily top ten.
            String localRanks = "WITH daily AS (SELECT ts, device, subscriber_id, AVG(amount) AS mean FROM "
                    + SOURCE + " GROUP BY ts, device, subscriber_id), ranked AS (SELECT *, ROW_NUMBER() "
                    + "OVER (PARTITION BY ts ORDER BY mean DESC, device, subscriber_id) AS pos FROM daily) "
                    + "SELECT ts FROM ranked WHERE device = 'x' AND subscriber_id = 0 AND pos <= 10";
            assertThat(oracle.execute(physical(localRanks)).isEmpty()).isTrue();

            var entry = factory.executeLogicalQueryUseCase();
            tracked.calls.clear();
            var mixed = entry.query(query);
            check(query, true, mixed, "exact-cube");
            assertThat(mixed.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrderElementsOf(expectedKeys).doesNotContainAnyElementsOf(subscriberOnlyKeys);
            assertThat(mixed.exactCubeTrace().residualSql()).singleElement().asString()
                    .contains("`ts` >= " + 5 * DAY, "`ts` < " + 15 * DAY,
                            "SUM(`amount`)", "COUNT(`amount`)", "GROUP BY `device`, `subscriber_id`")
                    .doesNotContain("ORDER BY", "LIMIT");
            assertThat(tracked.calls).containsExactlyElementsOf(mixed.exactCubeTrace().residualSql());
            assertThat(mixed.frame().rows().getFirst()).containsEntry("device", "y").containsEntry("value", 90.0);
            assertThat(mixed.frame().rows().get(1)).containsEntry("device", "x")
                    .containsEntry("subscriber_id", 0L).containsEntry("value", 60.0);

            expectedKeys.addAll(warm(factory, aggregate("AVG", "device, subscriber_id, shop, market", 5, 15, ""), 5, 15));
            tracked.calls.clear();
            var covered = entry.query(query);
            check(query, true, covered, "exact-cube");
            assertThat(covered.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                    .containsExactlyInAnyOrderElementsOf(expectedKeys).doesNotContainAnyElementsOf(subscriberOnlyKeys);
            assertThat(covered.exactCubeTrace().residualSql()).isEmpty();
            assertThat(tracked.calls).isEmpty();
            System.out.println("THIRTY_DAY_CUBE own=15 mixedOther=5 mixedSparkDays=10 fullOther=15 fullSparkSql=0");
        } finally {
            path = original;
        }
    }

    @Test void concurrentReadersRejectABucketReplacedAfterPlanningWhileDeltaAdvances() throws Exception {
        String original = path;
        path = scratch.resolve("concurrent-bucket-fault").toUri().toString();
        spark.sql(fixtureSql).write().format("delta").save(path);
        String aggregate = aggregate("AVG", "region", 0, HIGH, "");
        var queries = List.of(aggregate + " ORDER BY region NULLS FIRST",
                aggregate + " ORDER BY value DESC NULLS LAST, region NULLS LAST LIMIT 4",
                "WITH q AS (" + aggregate + ") SELECT region, value FROM q WHERE value IS NOT NULL",
                "SELECT region, SUM(value) AS amount FROM (" + aggregate + ") q GROUP BY region");
        try (var factory = factory(SCOPE, true);
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var keys = warm(factory, aggregate("AVG", "region, device", 0, HIGH, ""), 0, HIGH);
            String changedKey = keys.getFirst();
            var backend = (ValkeyCacheBackendAdapter) backendOf(factory);
            var delegate = backend.exactCubeStore();
            var allPlanned = new CompletableFuture<Void>();
            var releaseReads = new CompletableFuture<Void>();
            var planned = new AtomicInteger();
            var gatedStore = new ExactCubeStorePort() {
                @Override
                public List<ExactCubeFragment> candidates(CubePopulation population,
                        CubeInterval interval,
                        List<String> grain, Set<CubeMeasure> measures) {
                    return delegate.candidates(population, interval, grain, measures);
                }

                @Override
                public void visitBuckets(List<ExactCubeFragment> manifests,
                        BiConsumer<Integer, Optional<ResultFrame>> visitor) {
                    assertThat(manifests).extracting(ExactCubeFragment::bucketKey).contains(changedKey);
                    if (planned.incrementAndGet() == queries.size()) allPlanned.complete(null);
                    releaseReads.join();
                    delegate.visitBuckets(manifests, visitor);
                }

                @Override
                public boolean isPublished(String key) {
                    throw new AssertionError("The query route must not check warming state");
                }

                @Override
                public boolean storeBucket(String key, ResultFrame frame, Duration ttl, String generation,
                        CubePopulation population,
                        CubeInterval interval, List<String> grain, CubeColumns columns, String certificate) {
                    throw new AssertionError("The query route must not publish buckets");
                }
            };
            var catalog = new TableCatalog().register(RegisteredTable.of(SOURCE, path, Map.of("ts", "ts"), "ts"));
            var sqlAdapter = new ExactCubeSqlAdapter(Set.of(path), "ts");
            var exact = new ExactCubeExecution(sqlAdapter, gatedStore, tracked,
                    new BucketSourceResolver(sqlAdapter, tracked, SCOPE, "ts"),
                    Clock.systemUTC(), DAY,
                    CacheExecutionConfiguration.defaults().mergeWorkerCount(), workers, workers);
            var entry = new ExecuteLogicalQueryService(
                    new LogicalToPhysicalSqlTranslator(300, catalog), new CalciteCanonicalObjectFactory(),
                    (CachedQueryOperations) factory.executeCachedQueryUseCase(), tracked, exact, null);
            tracked.calls.clear();
            var requests = new ArrayList<CompletableFuture<QueryResult>>();
            for (String sql : queries) {
                requests.add(CompletableFuture.supplyAsync(() -> entry.query(sql), workers)
                        .whenComplete((result, failure) -> {
                            if (!allPlanned.isDone()) {
                                allPlanned.completeExceptionally(new AssertionError(
                                        "Request exited before all readers reached the selected buckets", failure));
                            }
                        }));
            }
            try {
                allPlanned.join();
                spark.newSession().sql("INSERT INTO delta.`" + path
                        + "` VALUES (0L, 'added-during-read', 'x', 1000)").collectAsList();
                backend.store(changedKey,
                        ResultFrame.builder().column("replacement", ColumnType.LONG).row(99L).build(), Duration.ofHours(1));
            } finally {
                releaseReads.complete(null);
            }
            for (int i = 0; i < requests.size(); i++) {
                var actual = requests.get(i).get();
                assertThat(actual.exactCubeTrace().route()).isEqualTo("latest-spark");

                assertThat(actual.exactCubeTrace().reason()).startsWith("recovery:");
                assertSameFrame(oracle.execute(physical(queries.get(i))), actual.frame(), i < 2, queries.get(i));
            }
            assertThat(tracked.calls).containsExactlyInAnyOrderElementsOf(queries.stream().map(this::translated).toList());
            assertThat(backend.multiGet(List.of(changedKey)).getFirst()).hasValueSatisfying(
                    frame -> assertThat(frame.columnNames()).containsExactly("replacement"));
            assertThat(factory.executeLogicalQueryUseCase().query(queries.getFirst()).frame().rows())
                    .anySatisfy(row -> assertThat(row).containsEntry("region", "added-during-read"));
        } finally {
            path = original;
        }
    }

    @Test void binaryDistinctStringsThatDecodeToTheSameJavaTextMustStayDistinct() {
        String originalPath = path;
        String originalFixture = fixtureSql;
        path = scratch.resolve("malformed-utf8-facts").toUri().toString();
        fixtureSql = """
                SELECT 0L AS ts, CAST(X'FF' AS STRING) AS region, 'x' AS device, 1 AS amount
                UNION ALL
                SELECT 0L, '�', 'x', 9
                UNION ALL
                SELECT 86400L, '�', 'x', 7
                """;
        try {
            spark.sql(fixtureSql).write().format("delta").save(path);
            assertThat(oracle.execute(physical("SELECT DISTINCT hex(CAST(region AS BINARY)) AS bytes FROM " + SOURCE))
                    .rows()).extracting(row -> row.get("bytes")).containsExactlyInAnyOrder("FF", "EFBFBD");
            String query = aggregate("AVG", "region", 0, 1, "");
            String producer = aggregate("AVG", "region, device", 0, 1, "");
            try (var factory = factory(SCOPE, true)) {
                var canonical = canonicalize(producer);
                var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator().generateQueryHash(canonical, 300);
                var warmer = (com.cascada.cache.domain.services.warming.WarmingOrchestrator) factory.warmCacheUseCase();
                var report = warmer.warmSinglePattern(hash, canonical, 0, DAY - 1, false);
                assertThat(report.bucketsWarmed()).isZero();
                assertThat(report.bucketsSkipped()).isEqualTo(1);
                String key = certifiedKeys(hash, 0, 1, DAY, SCOPE).getFirst();
                assertThat(backendOf(factory).existsForKeys(List.of(key))).containsExactly(false);
                var expected = oracle.execute(physical(query));
                assertThat(expected.rowCount()).isEqualTo(2);
                assertThat(expected.hasLossyStrings()).isTrue();
                var legal = oracle.execute(physical("SELECT region FROM " + SOURCE
                        + " WHERE ts = 0 AND hex(CAST(region AS BINARY)) = 'EFBFBD'"));
                assertThat(legal.rowCount()).isEqualTo(1);
                assertThat(legal.hasLossyStrings()).isFalse();

                var actual = factory.executeLogicalQueryUseCase().query(query);
                assertThat(actual.exactCubeTrace().route()).isEqualTo("existing");
                assertSameFrame(expected, actual.frame(), false, query);

                String twoDayProducer = aggregate("AVG", "region, device", 0, 2, "");
                warm(factory, twoDayProducer, 1, 2);
                String mixedQuery = aggregate("AVG", "region", 0, 2, "");
                var mixed = factory.executeLogicalQueryUseCase().query(mixedQuery);
                check(mixedQuery, false, mixed, "latest-spark");
                assertThat(mixed.exactCubeTrace().residualSql()).hasSize(1);
                assertThat(mixed.exactCubeTrace().reason()).startsWith("recovery:");

                // The ordinary bucket merge also encounters the lossy grouping keys in its gap.
                try (var ordinary = factory(SCOPE, false)) {
                    check(twoDayProducer, false, ordinary.executeLogicalQueryUseCase().query(twoDayProducer), null);
                }
            }
        } finally {
            path = originalPath;
            fixtureSql = originalFixture;
        }
    }

    @Test void ignoresOldBucketProvenanceAfterTheOrdinaryKeyIsOverwritten() {
        String producer = aggregate("AVG", "region, device", 0, 1, "");
        String consumer = aggregate("AVG", "region", 0, 1, "");
        try (var factory = factory(SCOPE, true)) {
            String key = warm(factory, producer, 0, 1).getFirst();
            var entry = factory.executeLogicalQueryUseCase();
            check(consumer, false, entry.query(consumer), "exact-cube");
            var backend = backendOf(factory);
            backend.store(key, ResultFrame.builder().column("corrupted", ColumnType.LONG).row(1L).build(), Duration.ofHours(1));
            tracked.calls.clear();
            var result = entry.query(consumer);
            check(consumer, false, result, "latest-spark");
            assertThat(tracked.calls).containsExactly(translated(consumer));
            assertThat(backend.multiGet(List.of(key)).getFirst()).hasValueSatisfying(frame ->
                    assertThat(frame.columnNames()).containsExactly("corrupted"));
        }
    }

    @Test void emptyOrdinaryBucketsPreserveGroupedAndScalarSqlSemantics() {
        String grouped = aggregate("AVG", "region", 12, 13, "");
        String scalar = "SELECT AVG(amount) AS mean FROM " + SOURCE + " WHERE ts >= " + 12 * DAY
                + " AND ts < " + 13 * DAY;
        try (var factory = factory(SCOPE, true)) {
            warm(factory, aggregate("AVG", "region, device", 12, 13, ""), 12, 13);
            var entry = factory.executeLogicalQueryUseCase();
            tracked.calls.clear();
            var groupedResult = entry.query(grouped);
            check(grouped, false, groupedResult, "exact-cube");
            assertThat(groupedResult.frame().rowCount()).isZero();
            var scalarResult = entry.query(scalar);
            check(scalar, false, scalarResult, "exact-cube");
            assertThat(scalarResult.frame().rowCount()).isEqualTo(1);
            assertThat(scalarResult.frame().isNullAt(0, 0)).isTrue();
            assertThat(tracked.calls).isEmpty();
        }
    }

    @Test void cancelledCompositionLeavesOrdinaryBucketsReadable() {
        String producer = aggregate("AVG", "region, device", 0, 1, "");
        String consumer = aggregate("AVG", "region", 0, 1, "");
        try (var factory = factory(SCOPE, true)) {
            var keys = warm(factory, producer, 0, 1);
            var entry = factory.executeLogicalQueryUseCase();
            var cancellation = new com.cascada.cache.domain.models.cancellation.QueryCancellation();
            tracked.afterSourceObservation.set(cancellation::cancel);
            try (var scope = new com.cascada.cache.domain.models.cancellation.QueryExecutionScope(cancellation)) {
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> entry.query(consumer))
                        .isInstanceOf(java.util.concurrent.CancellationException.class);
            }
            check(consumer, false, entry.query(consumer), "exact-cube");
            assertThat(backendOf(factory).existsForKeys(keys)).containsExactly(true);
        }
    }

    @Test void discardsACompositionWhenACommitChangesItsCoveredPopulation() {
        String original = path;
        path = scratch.resolve("bucket-race").toUri().toString();
        spark.sql(fixtureSql).write().format("delta").partitionBy("device").save(path);
        String query = aggregate("AVG", "region", 0, HIGH, "") + " ORDER BY region NULLS FIRST";
        try (var factory = factory(SCOPE, true)) {
            warm(factory, aggregate("AVG", "region, device", 0, 6, ""), 0, 6);
            long checksBefore = tracked.sourceChecks.sum();
            tracked.beforeExecute.set(() -> spark.newSession().sql("INSERT INTO delta.`" + path
                    + "` VALUES (518400L, 'added-in-gap', 'gap-writer', 700),"
                    + " (0L, 'added-in-cached-range', 'history-writer', 900)").collectAsList());
            tracked.calls.clear();

            var entry = factory.executeLogicalQueryUseCase();
            var result = entry.query(query);
            var trace = result.exactCubeTrace();
            check(query, true, result, "latest-spark");
            assertThat(trace.reason()).startsWith("recovery:");
            assertThat(trace.fragments()).hasSize(6);
            assertThat(trace.residualSql()).singleElement().asString()
                    .contains("SUM(`amount`)", "COUNT(`amount`)", "`ts` >= 518400");
            assertThat(tracked.calls).containsExactly(trace.residualSql().getFirst(), translated(query));
            assertThat(tracked.sourceChecks.sum()).isEqualTo(checksBefore + 1);
            assertThat(result.frame().rows())
                    .anySatisfy(row -> assertThat(row).containsEntry("region", "added-in-cached-range"));

            tracked.calls.clear();
            var later = entry.query(query);
            check(query, true, later, "exact-cube");
            assertThat(later.exactCubeTrace().fragments()).hasSize(5);
            assertThat(tracked.calls).containsExactlyElementsOf(later.exactCubeTrace().residualSql());
        } finally {
            path = original;
        }
    }

    @Test void closedHourWarmingAndCrossShapeReuseSurviveCommitsToTheLiveHour() {
        String original = path;
        path = scratch.resolve("hourly-stream").toUri().toString();
        spark.sql("""
                SELECT * FROM VALUES
                  (0L, 'closed', 'x', 10), (3599L, 'closed', 'y', 30), (3600L, 'live', 'x', 100)
                AS rows(ts, region, device, amount)
                """).write().format("delta").save(path);
        long hour = Duration.ofHours(1).getSeconds();
        String bounds = " FROM " + SOURCE + " WHERE ts >= 0 AND ts < " + hour;
        String producer = "SELECT region, device, AVG(amount) AS value" + bounds + " GROUP BY region, device";
        String consumer = "SELECT region, AVG(amount) AS value" + bounds + " GROUP BY region";
        var config = new CacheExecutionConfiguration(hour, 300, "ts");
        var settings = new EngineSettings(config, valkey.uri(), SOURCE, path, true, 8);
        try (var factory = new CascadaEngineFactory(settings, new LazyQueryExecutor(() -> tracked),
                ApplicationSettings.defaults(), true, SCOPE)) {
            var canonical = canonicalize(producer);
            var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator().generateQueryHash(canonical, 300);

            var warmer = factory.warmRecentBucketsUseCase();
            factory.recordQueryDemandUseCase().recordQuery(hash, canonical);
            long checksBefore = tracked.sourceChecks.sum();
            tracked.beforeExecute.set(() -> appendLiveHourRows(hour + 180));
            assertThat(warmer.warmLookbackWindow(hour + 180, Duration.ofHours(1)).bucketsWarmed()).isEqualTo(1);
            assertThat(tracked.sourceChecks.sum()).isEqualTo(checksBefore + 1);
            var key = certifiedKeys(hash, 0, 1, hour, SCOPE).getFirst();
            var liveKey = certifiedKeys(hash, 1, 2, hour, SCOPE).getFirst();
            assertThat(backendOf(factory).existsForKeys(List.of(key, liveKey))).containsExactly(true, false);

            var entry = factory.executeLogicalQueryUseCase();
            for (long commitSeconds : List.of(hour + 360, hour + 540)) {
                appendLiveHourRows(commitSeconds);
                tracked.calls.clear();
                var result = entry.query(consumer);
                check(consumer, false, result, "exact-cube");
                assertThat(result.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                        .containsExactly(key);
                assertThat(tracked.calls).isEmpty();
            }

            factory.recordQueryDemandUseCase().recordQuery(hash, canonical);
            tracked.calls.clear();
            var repeat = warmer.warmLookbackWindow(hour + 540, Duration.ofHours(1));
            assertThat(repeat.bucketsWarmed()).isEqualTo(1);
            assertThat(repeat.bucketsSkipped()).isEqualTo(1);
            assertThat(tracked.calls).hasSize(1);
        } finally {
            path = original;
        }
    }

    private void appendLiveHourRows(long timestamp) {
        spark.newSession().sql("INSERT INTO delta.`" + path
                + "` VALUES (" + timestamp + "L, 'live', 'x', 700)").collectAsList();
    }

    @Test void seededCompoundDeclinesStillMatchOrdinarySpark() {
        org.junit.jupiter.api.Assumptions.assumeTrue(Long.getLong("cascada.exact.fixture.rows", 64) <= 10000,
                "exhaustive join corpus uses the tiny fixture");
        var bounds = "ts >= 0 AND ts < " + HIGH * DAY;
        var small = "SELECT region, amount FROM " + SOURCE + " WHERE " + bounds + " AND ts < " + 2 * DAY;
        var cases = new ArrayList<>(List.of(
                "SELECT a.region, COUNT(*) AS n FROM (" + small + ") a LEFT JOIN (" + small
                        + ") b ON a.region <=> b.region WHERE b.amount IS NULL GROUP BY a.region",
                "SELECT region, amount FROM (" + small + " UNION ALL " + small + ") q EXCEPT ALL " + small,
                "SELECT region, SUM(CAST(amount AS DECIMAL(20, 3))) AS total FROM " + SOURCE
                        + " WHERE " + bounds + " GROUP BY ROLLUP(region, device)",
                "SELECT region, SUM(amount) AS value FROM " + SOURCE + " WHERE " + bounds
                        + " GROUP BY region ORDER BY value DESC, region LIMIT 5 OFFSET 1",
                "SELECT region, amount FROM (" + small + " UNION ALL " + small + ") q INTERSECT ALL " + small,
                "SELECT a.region, b.region AS other_region, COUNT(*) AS n FROM (" + small + ") a FULL JOIN ("
                        + small + ") b ON a.region = b.region AND b.amount > 0 GROUP BY a.region, b.region",
                "SELECT f.region, SUM(f.amount) AS total FROM " + SOURCE + " f WHERE f.region NOT IN "
                        + "(SELECT d.region FROM " + SOURCE + " d WHERE d.device = f.device) GROUP BY f.region",
                "SELECT f.region, SUM(f.amount) AS total FROM " + SOURCE + " f WHERE NOT EXISTS "
                        + "(SELECT 1 FROM " + SOURCE + " d WHERE d.device = f.device AND d.region = f.region) GROUP BY f.region",
                "SELECT region, device, GROUPING_ID(region, device) AS gid, COUNT(amount) AS n FROM " + SOURCE
                        + " WHERE " + bounds + " GROUP BY GROUPING SETS ((region, device), (region), ())",
                "SELECT device, amount, SUM(amount) OVER (PARTITION BY device ORDER BY amount NULLS LAST "
                        + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total, "
                        + "LAG(amount) OVER (PARTITION BY device ORDER BY amount NULLS LAST) AS prev_amount FROM "
                        + SOURCE + " WHERE " + bounds,
                "SELECT region, MAX(CAST(9007199254740993 AS BIGINT) + CAST(amount AS BIGINT)) AS exact "
                        + "FROM " + SOURCE + " WHERE " + bounds + " GROUP BY region",
                "SELECT region, SUM(amount) AS value FROM " + SOURCE + " WHERE "
                        + bounds + " AND RAND() >= 0 GROUP BY region"));
        var random = new java.util.Random(SEED);
        IntStream.range(0, 4).forEach(i -> {
            int bound = random.nextInt(HIGH) + 1;
            String base = "SELECT region, amount FROM " + SOURCE + " WHERE ts < " + bound * DAY;
            cases.add("WITH a AS (" + base + "), b AS (SELECT * FROM a UNION ALL SELECT * FROM a) "
                    + "SELECT region, COUNT(amount) AS n FROM b GROUP BY region "
                    + "ORDER BY n DESC, region NULLS FIRST LIMIT 10");
        });
        try (var factory = factory(SCOPE, true)) {
            var entry = factory.executeLogicalQueryUseCase();
            for (String sql : cases) {
                tracked.calls.clear();
                QueryResult answer;
                try {
                    answer = entry.query(sql);
                } catch (Exception candidateError) {
                    saveMismatch(sql, null, candidateError);
                    throw new AssertionError("Cascada failed for " + sql, candidateError);
                }
                check(sql, sql.contains(" LIMIT "), answer, "existing");
                assertThat(answer.exactCubeTrace().reason()).isEqualTo("unproven-sql-shape");
                assertThat(tracked.calls).hasSize(1);
            }
        }
        System.out.println("EXACT_CUBE_DECLINES seed=" + SEED + " cases=" + cases.size());
    }

    @Test void benchmarksFourAndSixShapesFromNormalValkeyBuckets() throws Exception {
        String original = path;
        path = scratch.resolve("large-buckets").toUri().toString();
        int factRows = 1_200_000;
        spark.sql("""
                SELECT pmod(id, 12) * 86400L AS ts, pmod(id, 257) AS region,
                       id AS device, id * 3 AS channel,
                       pmod(id, 17) AS publisher, CAST(pmod(id, 121) - 60 AS INT) AS amount
                FROM range(%d)
                """.formatted(factRows)).write().format("delta").save(path);
        var grains = List.of("region, device", "region, device, channel", "region, device, publisher",
                "region, channel", "region, channel, publisher", "region, device, channel, publisher");
        var defaults = ApplicationSettings.defaults();
        var settings = new ApplicationSettings(defaults.server(), defaults.warming(), defaults.tables(),
                new com.cascada.app.infra.configs.models.CacheSafetySettings(Set.of(), Set.of(), null, factRows));
        var json = new ObjectMapper();
        var client = HttpClient.newHttpClient();
        // The configured benchmark below permits larger buckets. Verify the same data
        // against the default warmer separately before measuring the configured path.
        try (var standard = factory(SCOPE, true, defaults)) {
            String sql = aggregate("AVG", grains.getFirst(), 0, 1, "");
            var canonical = canonicalize(sql);
            var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator().generateQueryHash(canonical, 300);
            var warmer = (com.cascada.cache.domain.services.warming.WarmingOrchestrator) standard.warmCacheUseCase();
            var report = warmer.warmSinglePattern(hash, canonical, 0, DAY - 1, false);
            assertThat(report.bucketsWarmed()).isZero();
            assertThat(report.bucketsSkipped()).isOne();
            assertThat(standard.executeLogicalQueryUseCase().query(sql).servedThroughCache()).isFalse();
        }
        int repetitions = Integer.getInteger("cascada.exact.benchmark.samples", 5);
        try (var factory = factory(SCOPE, true, settings)) {
            var raw = factory.executeLogicalQueryUseCase();
            var receipts = new CopyOnWriteArrayList<QueryResult>();
            var entry = (com.cascada.cache.domain.ports.in.ExecuteLogicalQueryUseCase) sql -> {
                var result = raw.query(sql);
                receipts.add(result);
                return result;
            };
            try (var http = new QueryHttpServer(TEST_SERVER, entry);
                 var baseline = new QueryHttpServer(TEST_SERVER,
                         sql -> new QueryResult(oracle.execute(physical(sql)), false))) {
                http.start();
                baseline.start();
                for (int shapes : List.of(4, 6)) {
                    factory.flushCacheUseCase().flushEverything();
                    int daysPerShape = 12 / shapes;
                    for (int index = 0; index < shapes; index++) {
                        int start = index * daysPerShape;
                        int end = start + daysPerShape;
                        warm(factory, aggregate("AVG", grains.get(index), start, end, ""), start, end);
                    }
                    String query = aggregate("AVG", "region", 0, 12, "") + " ORDER BY region NULLS FIRST";
                    var expected = new ByteArrayOutputStream();
                    QueryResponseEncoder.json(oracle.execute(physical(query)), expected);
                    var expectedJson = json.readTree(expected.toByteArray());
                    String body = json.writeValueAsString(Map.of("sql", query));
                    var cached = request(http.port(), body);
                    var direct = request(baseline.port(), body);
                    var warmup = client.send(cached, HttpResponse.BodyHandlers.ofByteArray());
                    assertThat(warmup.statusCode()).isEqualTo(200);
                    assertThat(json.readTree(warmup.body())).isEqualTo(expectedJson);
                    tracked.calls.clear();
                    receipts.clear();
                    long[] cacheNanos = new long[repetitions];
                    long[] sparkNanos = new long[repetitions];
                    for (int i = 0; i < repetitions; i++) {
                        long started = System.nanoTime();
                        var response = client.send(i % 2 == 0 ? cached : direct, HttpResponse.BodyHandlers.ofByteArray());
                        long elapsed = System.nanoTime() - started;
                        assertThat(response.statusCode()).isEqualTo(200);
                        assertThat(json.readTree(response.body())).isEqualTo(expectedJson);
                        started = System.nanoTime();
                        response = client.send(i % 2 == 0 ? direct : cached, HttpResponse.BodyHandlers.ofByteArray());
                        long second = System.nanoTime() - started;
                        assertThat(response.statusCode()).isEqualTo(200);
                        assertThat(json.readTree(response.body())).isEqualTo(expectedJson);
                        cacheNanos[i] = i % 2 == 0 ? elapsed : second;
                        sparkNanos[i] = i % 2 == 0 ? second : elapsed;
                    }
                    assertThat(tracked.calls).isEmpty();
                    assertThat(receipts).hasSize(repetitions).allSatisfy(result -> {
                        var trace = result.exactCubeTrace();
                        assertThat(trace.route()).isEqualTo("exact-cube");
                        assertThat(trace.fragments()).hasSize(12);
                        assertThat(trace.fragments().stream().map(ExactCubeFragment::grain).distinct().count())
                                .isEqualTo(shapes);
                        assertThat(trace.fragments().stream().mapToLong(ExactCubeFragment::rows).sum())
                                .isEqualTo(factRows);
                        assertThat(trace.residualSql()).isEmpty();
                    });
                    Arrays.sort(cacheNanos);
                    Arrays.sort(sparkNanos);
                    var fragments = receipts.getFirst().exactCubeTrace().fragments();
                    System.out.printf(java.util.Locale.ROOT,
                            "BUCKET_CUBE shapes=%d buckets=12 rows=%d compressed=%d decoded=%d cacheP50=%.3f cacheP95=%.3f sparkP50=%.3f sparkP95=%.3f%n",
                            shapes, factRows, fragments.stream().mapToLong(ExactCubeFragment::compressedBytes).sum(),
                            fragments.stream().mapToLong(ExactCubeFragment::decodedBytes).sum(),
                            percentile(cacheNanos, .50), percentile(cacheNanos, .95),
                            percentile(sparkNanos, .50), percentile(sparkNanos, .95));
                }
            }
        } finally {
            path = original;
        }
    }

    private HttpRequest request(int port, String body) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/query"))
                .timeout(Duration.ofSeconds(60)).POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }

    private static double percentile(long[] ordered, double quantile) {
        return ordered[(int) Math.ceil(quantile * ordered.length) - 1] / 1_000_000.0;
    }

    @Test void sqlErrorsRetainTheirSparkCondition() {
        var statements = List.of(
                "SELECT (SELECT amount FROM " + SOURCE + " WHERE ts = 0) AS v",
                "SELECT SUM(CAST(amount AS BIGINT) + CAST(9223372036854775807 AS BIGINT)) AS v "
                        + "FROM " + SOURCE + " WHERE amount > 0");
        try (var factory = factory(SCOPE, true)) {
            for (String sql : statements) {
                String expected = sparkCondition(() -> oracle.execute(physical(sql)));
                assertThat(sparkCondition(() -> factory.executeLogicalQueryUseCase().query(sql))).isEqualTo(expected);
            }
        }
        System.out.println("EXACT_CUBE_ERROR_PARITY cases=" + statements.size());
    }

    @Test void mixedCaseCteShadowingAgreesWithSpark() {
        String query = """
                WITH x AS (SELECT * FROM fact_data WHERE device = 'x'),
                     picked AS (
                         WITH X AS (SELECT * FROM fact_data WHERE device = 'y')
                         SELECT region, AVG(amount) AS value FROM x
                         WHERE ts >= 0 AND ts < 86400 GROUP BY region
                     )
                SELECT region, value FROM picked ORDER BY region NULLS FIRST
                """;
        try (var factory = factory(SCOPE, true)) {
            warm(factory, aggregate("AVG", "region, device", 0, 1, ""), 0, 1);
            check(query, true, factory.executeLogicalQueryUseCase().query(query), "existing");
        }
    }

    @Test void qualifiedLogicalMappingSurvivesAliasCaseDifferences() {
        String original = path;
        path = scratch.resolve("mixed-case-qualifier").toUri().toString();
        try {
            spark.sql("SELECT 0L AS ts, 13 AS amount, 41 AS amount_new").write().format("delta").save(path);
            var catalog = new TableCatalog().register(RegisteredTable.of(SOURCE, path,
                    Map.of("ts", "ts", "amount", "amount_new"), "ts"));
            var translator = new LogicalToPhysicalSqlTranslator(300, catalog);
            String query = "SELECT SUM(F.amount) AS total FROM fact_data AS f WHERE f.ts >= 0 AND f.ts < 86400";
            assertThat(oracle.execute(translator.translateToPhysicalSql(query)).valueAt(0, 0)).isEqualTo(41L);
        } finally {
            path = original;
        }
    }

    @Test void nonIntegralTimeUsesOriginalPredicateEvenWithAnOldOrdinaryBucket() {
        String original = path;
        path = scratch.resolve("fractional-time").toUri().toString();
        try {
            spark.sql("""
                    SELECT CAST(ts AS DECIMAL(12,2)) AS ts, region, device, amount
                    FROM VALUES (0.00, 'ordinary', 'x', 10), (86399.50, 'fractional-tail', 'x', 70)
                    AS v(ts, region, device, amount)
                    """).write().format("delta").save(path);
            String query = aggregate("AVG", "region", 0, 1, "");
            try (var old = factory(SCOPE, false); var enabled = factory(SCOPE, true)) {
                var canonical = canonicalize(query);
                var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator().generateQueryHash(canonical, 300);
                String oldKey = com.cascada.cache.domain.models.key.CacheKeyFactory.buildBucketKey(hash, 0, DAY);
                backendOf(old).store(oldKey,
                        ResultFrame.builder().column("region", ColumnType.STRING).row("old").build(), Duration.ofHours(1));
                var result = enabled.executeLogicalQueryUseCase().query(query);
                check(query, false, result, "latest-spark");
                assertThat(result.frame().rows()).anySatisfy(row -> assertThat(row).containsEntry("region", "fractional-tail"));
                long beforeBucketCheck = tracked.sourceChecks.sum();
                var legacy = old.executeLogicalQueryUseCase().query(query);
                assertThat(tracked.sourceChecks.sum()).isEqualTo(beforeBucketCheck + 1);
                check(query, false, legacy, null);
                assertThat(legacy.servedThroughCache()).isFalse();
            }
        } finally {
            path = original;
        }
    }

    @Test void sameQueryRequiresMatchingScopeAndSourceSchema() {
        String original = path;
        path = scratch.resolve("overwritten-schema").toUri().toString();
        try {
            spark.sql("SELECT 0L AS ts, 'before' AS region, 'x' AS device, 10 AS amount")
                    .write().format("delta").save(path);
            String query = aggregate("AVG", "region", 0, 1, "");
            try (var producer = factory(SCOPE, true); var otherScope = factory("other-scope", true)) {
                warm(producer, query, 0, 1);
                check(query, false, producer.executeLogicalQueryUseCase().query(query), "same-query-cache");
                var isolated = otherScope.executeLogicalQueryUseCase().query(query);
                check(query, false, isolated, "existing");
                assertThat(isolated.servedThroughCache()).isFalse();
                spark.sql("SELECT 0L AS ts, 'after' AS region, 'x' AS device, 41D AS amount")
                        .write().format("delta").mode("overwrite").option("overwriteSchema", "true").save(path);
                var overwritten = producer.executeLogicalQueryUseCase().query(query);
                check(query, false, overwritten, "latest-spark");
                assertThat(overwritten.frame().valueAt(0, 0)).isEqualTo("after");
            }
        } finally {
            path = original;
        }
    }

    @Test void reversedTimeBoundCannotReuseARangeThatIncludesExcludedRows() {
        String predicate = " AND 0 < ts";
        String consumer = aggregate("AVG", "region", 0, 4, predicate);
        try (var factory = factory(SCOPE, true)) {
            warm(factory, aggregate("AVG", "region, device", 0, 4, predicate), 0, 3);
            var result = factory.executeLogicalQueryUseCase().query(consumer);
            check(consumer, false, result, "exact-cube");
            assertThat(result.exactCubeTrace().fragments()).extracting(ExactCubeFragment::interval)
                    .containsExactly(new CubeInterval(DAY, 2 * DAY), new CubeInterval(2 * DAY, 3 * DAY));
            assertThat(result.frame().rows()).noneSatisfy(row -> assertThat(row).containsEntry("region", "local-winner"));
        }
    }

    @Test void aTimestampMoveAndDeleteRetireTheOldClosedBucketPopulation() {
        String original = path;
        path = scratch.resolve("closed-correction").toUri().toString();
        try {
            spark.sql("""
                    SELECT * FROM VALUES (0L, 'original', 'x', 10), (86400L, 'keep', 'y', 19)
                    AS v(ts, region, device, amount)
                    """).write().format("delta").partitionBy("device").save(path);
            String producer = aggregate("AVG", "region, device", 0, 2, "");
            String consumer = aggregate("AVG", "region", 0, 2, "");
            try (var factory = factory(SCOPE, true)) {
                var entry = factory.executeLogicalQueryUseCase();
                var originalBuckets = warm(factory, producer, 0, 2);
                check(consumer, false, entry.query(consumer), "exact-cube");

                spark.newSession().sql("UPDATE delta.`" + path
                        + "` SET ts = 86400, region = 'moved' WHERE region = 'original'").collectAsList();
                var moved = entry.query(consumer);
                check(consumer, false, moved, "existing");
                assertThat(moved.servedThroughCache()).isFalse();
                assertThat(moved.frame().rows()).anySatisfy(row -> assertThat(row).containsEntry("region", "moved"));

                var movedBuckets = warm(factory, producer, 0, 2);
                spark.newSession().sql("DELETE FROM delta.`" + path + "` WHERE region = 'moved'").collectAsList();
                var deleted = entry.query(consumer);
                check(consumer, false, deleted, "exact-cube");
                assertThat(deleted.frame().rows()).noneSatisfy(row -> assertThat(row).containsEntry("region", "moved"));
                assertThat(deleted.exactCubeTrace().fragments()).extracting(ExactCubeFragment::bucketKey)
                        .containsExactlyInAnyOrder(movedBuckets.getFirst(), originalBuckets.getLast())
                        .doesNotContain(movedBuckets.getLast());
            }
        } finally {
            path = original;
        }
    }

    @Test void literalOverAnInnerScalarAggregatePreservesItsSingleRow() {
        String sql = "SELECT 7 AS marker FROM (SELECT COUNT(*) AS n FROM " + SOURCE
                + " WHERE ts >= 0 AND ts < 86400) counts";
        try (var factory = factory(SCOPE, false)) {
            var answer = factory.executeLogicalQueryUseCase().query(sql);
            check(sql, false, answer, null);
            assertThat(answer.frame().rowCount()).isEqualTo(1);
        }
    }

    private static String sparkCondition(Runnable call) {
        try {
            call.run();
        } catch (Exception failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof SparkThrowable sqlError) return sqlError.getCondition();
            }
            throw new AssertionError("missing Spark SQL condition", failure);
        }
        throw new AssertionError("expected a Spark SQL error");
    }

    private String translated(String sql) {
        var catalog = new TableCatalog().register(RegisteredTable.of(SOURCE, path, Map.of("ts", "ts"), "ts"));
        return new LogicalToPhysicalSqlTranslator(300, catalog).translateToPhysicalSql(sql);
    }

    private com.cascada.cache.domain.models.query.CanonicalQueryObject canonicalize(String sql) {
        return new CalciteCanonicalObjectFactory().canonicalize(translated(sql));
    }

    private List<String> warm(CascadaEngineFactory factory, String sql, long low, long high) {
        var canonical = canonicalize(sql);
        var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator().generateQueryHash(canonical, 300);
        var warmer = (com.cascada.cache.domain.services.warming.WarmingOrchestrator) factory.warmCacheUseCase();
        assertThat(warmer.warmSinglePattern(hash, canonical, low * DAY, high * DAY - 1, false).bucketsWarmed())
                .isEqualTo((int) (high - low));
        return certifiedKeys(hash, low, high, DAY, SCOPE);
    }

    private List<String> certifiedKeys(com.cascada.identity.domain.models.QueryHash hash, long low, long high,
                                       long width, String scope) {
        var source = tracked.spark.currentSource(path, scope).orElseThrow();
        var intervals = java.util.stream.LongStream.range(low, high)
                .mapToObj(day -> new CubeInterval(day * width, (day + 1) * width)).toList();
        var certificates = tracked.certifyBuckets(source, "ts", intervals);
        return intervals.stream().map(interval -> com.cascada.cache.domain.models.key.CacheKeyFactory.buildCertifiedBucketKey(
                hash, interval.start(), width, certificates.get(interval))).toList();
    }

    private CascadaEngineFactory factory(String scope, boolean enabled) {
        return factory(scope, enabled, ApplicationSettings.defaults());
    }

    private CascadaEngineFactory factory(String scope, boolean enabled, ApplicationSettings application) {
        var settings = new EngineSettings(CacheExecutionConfiguration.defaults(), valkey.uri(), SOURCE, path, true, 8);
        return new CascadaEngineFactory(settings, new LazyQueryExecutor(() -> tracked), application, enabled, scope);
    }

    private void check(String sql, boolean ordered, QueryResult actual, String route) {
        var expected = oracle.execute(physical(sql));
        String message = "seed=" + SEED + " SQL=" + sql;
        try {
            assertThat(actual.exactCubeTrace() == null ? null : actual.exactCubeTrace().route())
                    .as("%s trace=%s", message, actual.exactCubeTrace()).isEqualTo(route);

            assertSameFrame(expected, actual.frame(), ordered, message);
        } catch (AssertionError mismatch) {
            saveMismatch(sql, actual, mismatch);
            throw mismatch;
        }
    }

    private static void assertSameFrame(ResultFrame expected, ResultFrame actual, boolean ordered, String context) {
        assertThat(actual.columnNames()).as(context).isEqualTo(expected.columnNames());
        assertThat(actual.columnTypes()).as(context).isEqualTo(expected.columnTypes());
        assertThat(actual.rowCount()).as(context).isEqualTo(expected.rowCount());
        if (ordered) {
            assertThat(actual.rows()).as(context).containsExactlyElementsOf(expected.rows());
        } else {
            assertThat(multiset(actual)).as(context).isEqualTo(multiset(expected));
        }
    }

    private void saveMismatch(String sql, QueryResult result, Throwable mismatch) {
        try {
            var directory = Path.of(System.getProperty("cascada.exact.mismatch.dir", "target/exact-cube-mismatches"));
            Files.createDirectories(directory);
            var reproduction = new LinkedHashMap<String, Object>();
            reproduction.put("seed", SEED);
            reproduction.put("sql", sql);
            reproduction.put("fixtureSql", fixtureSql);
            reproduction.put("trace", result == null ? null : result.exactCubeTrace());
            reproduction.put("sparkSubmissions", List.copyOf(tracked.calls));
            reproduction.put("firstDifference", mismatch.getMessage());
            new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(
                    Files.createTempFile(directory, "exact-cube-", ".json").toFile(), reproduction);
        } catch (Exception artifactError) {
            mismatch.addSuppressed(artifactError);
        }
    }

    private static Map<Map<String, Object>, Long> multiset(ResultFrame frame) {
        Map<Map<String, Object>, Long> counts = new HashMap<>();
        for (var row : frame.rows()) counts.merge(row, 1L, Long::sum);
        return counts;
    }

    private String physical(String sql) {
        return sql.replaceAll("\\b" + SOURCE + "\\b", "delta.`" + path + "`");
    }

    private static String aggregate(String operation, String grain, long low, long high, String filter) {
        return "SELECT " + grain + ", " + operation + "(amount) AS value FROM " + SOURCE
                + " WHERE ts >= " + low * DAY + " AND ts < " + high * DAY + filter + " GROUP BY " + grain;
    }

    private static final class TrackingExecutor implements LatestQueryExecutorPort {
        final List<String> calls = new CopyOnWriteArrayList<>();
        final LongAdder sourceChecks = new LongAdder();
        final AtomicReference<Runnable> beforeExecute = new AtomicReference<>();
        final AtomicReference<Runnable> afterSourceObservation = new AtomicReference<>();
        private final SparkDeltaQueryExecutor spark;

        TrackingExecutor(SparkDeltaQueryExecutor spark) {
            this.spark = spark;
        }

        @Override public Optional<CompositeArithmetic> compositeArithmetic(String ingredientSql) {
            return spark.compositeArithmetic(ingredientSql);
        }

        @Override public Optional<ExactCubeSource> currentSource(String path, String scope) {
            sourceChecks.increment();
            var source = spark.currentSource(path, scope);
            Runnable hook = afterSourceObservation.getAndSet(null);
            if (hook != null) hook.run();
            return source;
        }

        @Override public Map<CubeInterval, String> certifyBuckets(ExactCubeSource source, String timeColumn,
                                                                  List<CubeInterval> intervals) {
            return spark.certifyBuckets(source, timeColumn, intervals);
        }

        @Override public Optional<ResultFrame> executeBucket(String sql, BucketSourceBinding source,
                                                              CubeInterval interval, String certificate) {
            trackExecution(sql);
            return spark.executeBucket(sql, source, interval, certificate);
        }

        @Override public ResultFrame executeWithAggregate(String sql, String relation,
                                                          ResultFrame frame, List<CubeColumnType> types) {
            trackExecution(sql);
            return spark.executeWithAggregate(sql, relation, frame, types);
        }

        private void trackExecution(String sql) {
            Runnable hook = beforeExecute.getAndSet(null);
            if (hook != null) hook.run();
            assertThat(sql).doesNotContainIgnoringCase(" AS OF ");
            calls.add(sql);
        }

        @Override public ResultFrame execute(String sql) {
            trackExecution(sql);
            return spark.execute(sql);
        }
    }
}
