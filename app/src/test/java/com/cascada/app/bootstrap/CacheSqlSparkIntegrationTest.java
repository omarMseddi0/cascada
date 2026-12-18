package com.cascada.app.bootstrap;

import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.app.infra.configs.*;
import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.infra.configs.models.TableSettings;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.spark.infra.spark.SparkDeltaQueryExecutor;
import java.time.Duration;
import java.util.*;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.RegisterExtension;
import static org.assertj.core.api.Assertions.*;

/** Real Spark SQL differential check. A temporary view substitutes only for the Delta storage location. */
@EnabledIfSystemProperty(named="cascada.cache.spark.integration", matches="true")
@EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
class CacheSqlSparkIntegrationTest {
    @RegisterExtension
    final ValkeyTestDatabase valkey = new ValkeyTestDatabase();

    @Test void coldMixedAndWarmAnswersMatchSparkForThePythonCoreShapes() {
        SparkSession session = LocalSparkFixtures.localSession().master("local[2]").appName("cascada-cache-parity")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.ansi.enabled", "false").getOrCreate();
        try (var spark = new SparkDeltaQueryExecutor(session)) {
            session.sparkContext().setLogLevel("ERROR");
            session.sql("CREATE OR REPLACE TEMP VIEW traffic AS SELECT CAST(id % 2 AS STRING) AS app, "
                    + "CAST(id % 3 AS STRING) AS device, id * 60 AS ts, id AS bytes, "
                    + "CAST(id % 7 AS DECIMAL(12,2)) AS x FROM range(0,2880,1,2)");
            var settings = new EngineSettings(CacheExecutionConfiguration.defaults(), valkey.uri(),
                    "traffic", "/lake/raw", true, 20);
            var application = new ApplicationSettings(ServerSettings.defaults(),
                    new WarmingSettings(true, Duration.ofHours(1), Duration.ofDays(7), 100),
                    List.of(TableSettings.builder()
                            .logicalName("traffic")
                            .deltaPath("/lake/raw")
                            .columnMappings(Map.of("app", "app", "device", "device",
                                    "ts", "ts", "bytes", "bytes", "x", "x"))
                            .timeColumns(Set.of("ts"))
                            .build()));
            try (var engine = new CascadaEngineFactory(settings,
                    sql -> spark.execute(sql.replace("delta.`/lake/raw`", "traffic")), application)) {
                List<String> queries = List.of(
                        "SELECT app,AVG(x) AS avg_x,SUM(bytes) AS total FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY app ORDER BY app",
                        "SELECT app,(SUM(bytes)+COUNT(*))*2 AS total FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY app ORDER BY app",
                        "SELECT CAST(FLOOR(ts/3600)*3600 AS BIGINT) AS ts,app,SUM(bytes) AS total FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY CAST(FLOOR(ts/3600)*3600 AS BIGINT),app ORDER BY ts,app",
                        "SELECT CAST(FLOOR(ts/300)*300 AS BIGINT) AS ts,app,SUM(bytes) AS total FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY CAST(FLOOR(ts/300)*300 AS BIGINT),app ORDER BY ts,app",
                        "SELECT app,SUM(value) AS total FROM (SELECT app,SUM(bytes) AS value FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY app) q GROUP BY app ORDER BY app",
                        "SELECT app,AVG(x) AS avg_x FROM traffic WHERE ts>=0 AND ts<=172799 AND app='missing' GROUP BY app",
                        "WITH totals AS (SELECT app,SUM(bytes) AS value FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY app) SELECT app,value FROM totals",
                        "SELECT t.app,SUM(t.bytes+u.bytes) AS total FROM traffic t JOIN traffic u ON t.ts=u.ts WHERE t.ts>=0 AND t.ts<=172799 GROUP BY t.app");
                for (String sql : queries) {
                    ResultFrame expected = spark.execute(sql);
                    equalFrames(engine.executeLogicalQueryUseCase().query(sql).frame(), expected);
                    engine.warmCacheUseCase().warmRequestedWindow(new WarmWindowRequest(0, 86399, false));
                    equalFrames(engine.executeLogicalQueryUseCase().query(sql).frame(), expected);
                    engine.warmCacheUseCase().warmRequestedWindow(new WarmWindowRequest(86400, 172799, false));
                    equalFrames(engine.executeLogicalQueryUseCase().query(sql).frame(), expected);
                }
            }
            session.sql("CREATE OR REPLACE TEMP VIEW mapped_traffic AS SELECT app AS D1,ts AS T1,bytes AS M1,x AS X1 FROM traffic");
            var mappedSettings = new EngineSettings(new CacheExecutionConfiguration(86400, 300, "T1"),
                    valkey.uri(), "mapped", "/lake/mapped", true, 10);
            var mappedApplication = new ApplicationSettings(ServerSettings.defaults(), WarmingSettings.defaults(),
                    List.of(TableSettings.builder()
                            .logicalName("mapped")
                            .deltaPath("/lake/mapped")
                            .columnMappings(Map.of("app", "D1", "ts", "T1", "bytes", "M1", "x", "X1"))
                            .timeColumns(Set.of("ts"))
                            .build()));
            try (var engine = new CascadaEngineFactory(mappedSettings,
                    sql -> spark.execute(sql.replace("delta.`/lake/mapped`", "mapped_traffic")), mappedApplication)) {
                for (String sql : List.of(
                        "SELECT app,SUM(bytes) AS total FROM (SELECT * FROM mapped) q WHERE ts>=0 AND ts<=172799 GROUP BY app",
                        "WITH q AS (SELECT * FROM mapped) SELECT app,SUM(bytes) AS total FROM q WHERE ts>=0 AND ts<=172799 GROUP BY app")) {
                    equalFrames(engine.executeLogicalQueryUseCase().query(sql).frame(),
                            spark.execute("SELECT app,SUM(bytes) AS total FROM traffic WHERE ts>=0 AND ts<=172799 GROUP BY app"));
                }
                for (String sql : List.of(
                        "SELECT renamed,SUM(metric) AS total FROM (SELECT app,bytes FROM mapped) q(renamed,metric) GROUP BY renamed",
                        "WITH q(renamed,metric) AS (SELECT app,bytes FROM mapped) SELECT renamed,SUM(metric) AS total FROM q GROUP BY renamed")) {
                    equalFrames(engine.executeLogicalQueryUseCase().query(sql).frame(),
                            spark.execute("SELECT app AS renamed,SUM(bytes) AS total FROM traffic GROUP BY app"));
                }
            }
        } finally { session.stop(); }
    }

    private static void equalFrames(ResultFrame actual, ResultFrame expected) {
        assertThat(actual.columnNames()).isEqualTo(expected.columnNames());
        assertThat(actual.columnTypes()).isEqualTo(expected.columnTypes());
        assertThat(actual.rows().stream().map(Map::toString).sorted().toList())
                .isEqualTo(expected.rows().stream().map(Map::toString).sorted().toList());
    }

    @Test
    void warmedGroupingSetsRetainSubtotalRows(@org.junit.jupiter.api.io.TempDir java.nio.file.Path temp) {
        verifyWarmAnswer(temp, false,
                "SELECT * FROM VALUES ('TN',1L,3),('TN',2L,4) AS t(country,ts,bytes)",
                "SELECT country,SUM(z) AS v FROM (SELECT country,ts,SUM(bytes) AS z FROM traffic "
                        + "WHERE ts>=0 AND ts<86400 GROUP BY country,ROLLUP(ts)) q GROUP BY country");
    }

    @Test
    void completeBucketKeepsNativeIntegralAverage(@org.junit.jupiter.api.io.TempDir java.nio.file.Path temp) {
        verifyWarmAnswer(temp, true,
                "SELECT 1L AS ts, CAST(2147483647-id%2 AS INT) AS bytes FROM range(0,5000000,1,1)",
                "SELECT AVG(bytes) AS v FROM traffic WHERE ts>=0 AND ts<86400");
    }

    private void verifyWarmAnswer(java.nio.file.Path temp, boolean exact, String data, String query) {
        var session = LocalSparkFixtures.localDeltaSession().master("local[2]").appName("warm-parity").getOrCreate();
        try (var spark = new SparkDeltaQueryExecutor(session)) {
            session.sparkContext().setLogLevel("ERROR");
            String path = temp.resolve("traffic").toString();
            session.sql(data).write().format("delta").save(path);
            var settings = new EngineSettings(CacheExecutionConfiguration.defaults(), valkey.uri(),
                    "traffic", path, true, 20);
            var application = new ApplicationSettings(ServerSettings.defaults(),
                    new WarmingSettings(true, Duration.ofHours(1), Duration.ofDays(7), 100), List.of());
            try (var factory = new CascadaEngineFactory(settings, spark, application, exact, "test")) {
                var expected = spark.execute(query.replace("traffic", "delta.`" + path + "`"));
                var queries = factory.executeLogicalQueryUseCase();
                equalFrames(queries.query(query).frame(), expected);
                var report = factory.warmCacheUseCase().warmRequestedWindow(new WarmWindowRequest(0, 86399, false));
                assertThat(report.bucketsWarmed()).isEqualTo(1);
                var warm = queries.query(query);
                assertThat(warm.servedThroughCache()).isTrue();
                equalFrames(warm.frame(), expected);
            }
        } finally {
            session.stop();
        }
    }
}
