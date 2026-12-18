package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.services.query.ExecuteLogicalQueryService;
import com.cascada.cache.domain.services.safety.SafetyRuleRegistry;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.safety.CacheConfiguration;
import com.cascada.cache.domain.models.time.GapPlan;
import com.cascada.sql.infra.dialect.MySqlToSparkFunctionTranslator;
import com.cascada.sql.infra.configs.models.RegisteredTable;
import com.cascada.sql.infra.configs.TableCatalog;
import com.cascada.sql.infra.exceptions.UnsupportedSqlException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.*;

class SqlCorrectnessRegressionTest {
    private final CalciteCanonicalObjectFactory factory = new CalciteCanonicalObjectFactory();

    @Test void preservesLiteralWhitespaceAndIdentifierWhitespace() {
        String sql = "SELECT 'a  b', `a  b` FROM t WHERE name = 'a  b'";
        assertThat(CalciteSql.unparse(CalciteSql.parseQuery(sql))).contains("'a  b'", "`a  b`");
    }

    @Test void retainsTimeBusinessPredicatesWhenReplacingBounds() {
        String result = new GapQueryBuilder("ts", 86400).buildGapQuery(
                "SELECT SUM(x) FROM t WHERE ts>=0 AND ts<=172799 AND MOD(ts,2)=0",
                new GapPlan(Optional.empty(), List.of(0L), Optional.empty()));
        assertThat(result).contains("MOD(ts, 2) = 0", "ts <= 86399").doesNotContain("172799");
    }

    @Test void dialectRewritesCodeButNeverLiteralOrCommentText() {
        String result = new MySqlToSparkFunctionTranslator().translate(
                "SELECT NOW(), 'NOW() AS CHAR', `NOW()` /* NOW() AS CHAR */");
        assertThat(result).contains("current_timestamp()", "'NOW() AS CHAR'", "`NOW()`", "/* NOW() AS CHAR */");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT AVG(x) FROM t WHERE ts>=0 AND ts<=172799",
            "SELECT country,SUM(x) AS n FROM t WHERE ts>=0 AND ts<=172799 GROUP BY country ORDER BY n+1 LIMIT 1",
            "SELECT country,SUM(x) AS n FROM t WHERE ts>=0 AND ts<=172799 GROUP BY country ORDER BY n LIMIT 1 OFFSET 1"
    })
    void unsupportedMergeShapesExecuteDirectly(String sql) {
        var canonical = factory.canonicalize(sql);
        assertThat(SafetyRuleRegistry.defaultRegistry().evaluate(canonical, CacheConfiguration.defaults()).isBypass()).isTrue();
    }

    @Test void aliasedAverageIsCachedThroughSumAndCountIngredients() {
        var canonical = factory.canonicalize("SELECT AVG(x) AS mean FROM t WHERE ts>=0 AND ts<=172799");
        assertThat(SafetyRuleRegistry.defaultRegistry().evaluate(canonical, CacheConfiguration.defaults()).isBypass()).isFalse();
    }

    @Test void missingTimeRangeFallsBackToTranslatedSql() {
        AtomicReference<String> executed = new AtomicReference<>();
        var service = new ExecuteLogicalQueryService(s -> "SELECT SUM(x) FROM physical", factory,
                c -> { throw new AssertionError("cache must be bypassed"); },
                s -> { executed.set(s); return ResultFrame.empty(); });
        assertThat(service.query("SELECT SUM(x) FROM logical").servedThroughCache()).isFalse();
        assertThat(executed.get()).isEqualTo("SELECT SUM(x) FROM physical");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "RAND() < 0.5",
            "CURRENT_TIMESTAMP > TIMESTAMP '2026-01-01 00:00:00'",
            "(CURRENT_TIMESTAMP) > TIMESTAMP '2026-01-01 00:00:00'",
            "UNKNOWN_UDF(region) > 0"
    })
    void volatileAndUnclassifiedFunctionsBypassCacheCanonicalization(String predicate) {
        assertThatThrownBy(() -> factory.canonicalize(
                "SELECT SUM(x) FROM t WHERE ts >= 0 AND ts <= 100 AND " + predicate))
                .isInstanceOf(com.cascada.sql.infra.exceptions.UnsupportedSqlException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SUM", "MAX"})
    void deterministicStandardAggregatesRemainCacheEligible(String aggregate) {
        var canonical = factory.canonicalize(
                "SELECT " + aggregate + "(x) FROM t WHERE ts >= 0 AND ts <= 86399");

        assertThat(SafetyRuleRegistry.defaultRegistry()
                .evaluate(canonical, CacheConfiguration.defaults()).isBypass()).isFalse();
    }

    @Test
    void qualifiedAggregateLookingFunctionsAreNotAssumedToBeStandardAggregates() {
        assertThatThrownBy(() -> factory.canonicalize(
                "SELECT custom.SUM(x) FROM t WHERE ts >= 0 AND ts <= 100"))
                .isInstanceOf(com.cascada.sql.infra.exceptions.UnsupportedSqlException.class);
    }

    @Test
    void quotedContextFunctionNamesRemainOrdinaryColumnReferences() {
        var canonical = factory.canonicalize(
                "SELECT SUM(x) FROM t WHERE ts >= 0 AND ts <= 86399 AND `CURRENT_TIMESTAMP` > 0");
        assertThat(SafetyRuleRegistry.defaultRegistry().evaluate(canonical, CacheConfiguration.defaults())
                .isBypass()).isFalse();
    }

    @Test void volatileQueryFallsBackToDirectExecution() {
        AtomicReference<String> executed = new AtomicReference<>();
        String sql = "SELECT SUM(x) FROM logical WHERE ts >= 0 AND ts <= 100 AND RAND() < 0.5";
        var service = new ExecuteLogicalQueryService(s -> s, factory,
                c -> { throw new AssertionError("volatile query must bypass cache"); },
                s -> { executed.set(s); return ResultFrame.empty(); });

        assertThat(service.query(sql).servedThroughCache()).isFalse();
        assertThat(executed.get()).isEqualTo(sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "EXISTS (SELECT 1 FROM t d WHERE d.group_id = e.group_id)",
            "group_id IN (SELECT group_id FROM t WHERE x > 0)"
    })
    void nestedPredicatesUseAuthoritativeSql(String predicate) {
        String sql = "SELECT SUM(x) AS n FROM t e WHERE ts >= 0 AND ts <= 86399 AND " + predicate;
        assertThatThrownBy(() -> factory.canonicalize(sql))
                .isInstanceOf(UnsupportedSqlException.class).hasMessageContaining("nested query scopes");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT SUM(a) AS n FROM (SELECT SUM(x) AS a, SUM(y) AS b FROM t WHERE ts >= 0 AND ts <= 86399) q(b, a)",
            "SELECT SUM(a) AS n FROM (SELECT SUM(x) AS a, SUM(y) AS a FROM t WHERE ts >= 0 AND ts <= 86399) q"
    })
    void derivedAliasesWithAmbiguousOrReorderedBindingsAreNotFlattened(String sql) {
        assertThat(CacheQueryFlattener.flatten(sql)).isEqualTo(sql);
        assertThatThrownBy(() -> factory.canonicalize(sql)).isInstanceOf(UnsupportedSqlException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SUM(x)", "COUNT(*)"})
    void scalarRollupOverGroupedRowsKeepsTheOriginalQuery(String innerAggregate) {
        String sql = """
                SELECT SUM(total) AS total
                FROM (
                    SELECT device, %s AS total FROM t WHERE ts >= 0 AND ts <= 86399 GROUP BY device
                ) AS grouped
                """.formatted(innerAggregate);
        assertThat(CacheQueryFlattener.flatten(sql)).isEqualTo(sql);
        assertThatThrownBy(() -> factory.canonicalize(sql)).isInstanceOf(UnsupportedSqlException.class);
    }

    @Test void flatteningPreservesAnUnclassifiedOuterAggregateCall() {
        String sql = """
                SELECT device, custom.`SUM`(total) AS total
                FROM (SELECT device, SUM(x) AS total FROM t WHERE ts >= 0 AND ts <= 86399 GROUP BY device) AS q
                GROUP BY device
                """;
        assertThat(CacheQueryFlattener.flatten(sql)).isEqualTo(sql);
        assertThatThrownBy(() -> factory.canonicalize(sql)).isInstanceOf(UnsupportedSqlException.class);
    }

    @Test void timeBucketingRetainsTheInternalTimeColumnName() {
        var catalog = new TableCatalog().register(RegisteredTable.of("t", "/tmp/t", Map.of("ts", "ts"), "ts"));
        String result = new LogicalToPhysicalSqlTranslator(300, catalog).translateToPhysicalSql(
                "SELECT ts,SUM(x) FROM t WHERE ts>=0 AND ts<=172799 GROUP BY ts");
        assertThat(result).contains("AS BIGINT) ts");
        assertThat(factory.canonicalize(result).logicSignature()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"ROLLUP(ts)", "CUBE(ts)", "GROUPING SETS ((ts), ())"})
    void nestedGroupingSetsArePreservedInStorageAndGapWindows(String grouping) {
        String sql = "SELECT country,SUM(z) AS v FROM (SELECT country,ts,SUM(bytes) AS z FROM traffic "
                + "WHERE ts>=0 AND ts<172800 GROUP BY country," + grouping + ") q GROUP BY country";
        var nested = factory.canonicalize(sql);
        var simple = factory.canonicalize("SELECT country,SUM(bytes) AS v FROM traffic "
                + "WHERE ts>=0 AND ts<172800 GROUP BY country");
        var hash = new com.cascada.cache.domain.services.hashing.QueryHashGenerator();
        assertThat(hash.generateQueryHash(nested)).isNotEqualTo(hash.generateQueryHash(simple));
        var builder = new GapQueryBuilder("ts", 86400);
        var gap = new GapPlan(Optional.empty(), List.of(86400L), Optional.empty());
        for (var rewritten : List.of(builder.buildGapQuery(nested.physicalSql(), gap),
                builder.buildStorageQuery(nested.physicalSql(), gap, 300))) {
            assertThat(rewritten).contains("SUM(z)", "SUM(bytes)", "ts >= 86400", "ts <= 172799",
                    grouping.substring(0, grouping.indexOf('(')).trim());
        }
    }
}
