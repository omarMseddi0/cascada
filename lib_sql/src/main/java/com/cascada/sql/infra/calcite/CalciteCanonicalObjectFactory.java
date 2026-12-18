package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.models.hashing.HashComponents;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import com.cascada.cache.domain.models.query.BucketLayout;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.OrderByClause;
import com.cascada.cache.domain.models.query.PostProcessing;
import com.cascada.cache.domain.models.query.QueryMetadata;
import com.cascada.cache.domain.models.time.CacheTimeConstants;
import com.cascada.cache.domain.ports.out.SqlCanonicalizerPort;
import com.cascada.sql.infra.configs.models.TimeDimensionMap;
import com.cascada.sql.infra.exceptions.UnsupportedSqlException;
import com.cascada.sql.infra.models.calcite.aggregate.NormalizedAggregates;
import com.cascada.sql.infra.models.calcite.aggregate.SelectAggregates;
import com.cascada.sql.infra.models.calcite.query.ParsedSqlQuery;
import com.cascada.sql.infra.models.calcite.time.CanonicalTimeRangeExtraction;
import com.cascada.sql.infra.models.calcite.time.CanonicalTimeSeriesShape;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;

/**
 * Compiles a physical SELECT into the cache's query model. The model captures the query's identity,
 * requested time window, aggregate merge rules, and final ordering and limit.
 *
 * <p>Unsupported shapes raise {@link UnsupportedSqlException} so the caller can execute the original
 * SQL directly in Spark.
 */
public final class CalciteCanonicalObjectFactory implements SqlCanonicalizerPort {

    /**
     * The {@link SqlCanonicalizerPort} entry point — this is the seam the cache actually depends on.
     * All one-argument entry points use this factory's configured time dimensions; the two-argument
     * overload permits an explicit per-call override.
     */
    @Override
    public CanonicalQueryObject canonicalize(String physicalSql) {
        return extractCanonicalObjectFromSql(physicalSql, configuredTimeDimensions);
    }

    private final TimeDimensionMap configuredTimeDimensions;
    private final Set<String> hotBatchPaths;
    private final int storageStepSeconds;

    public CalciteCanonicalObjectFactory() { this(TimeDimensionMap.defaults()); }

    public CalciteCanonicalObjectFactory(TimeDimensionMap timeDimensions) {
        this(timeDimensions, null);
    }

    public CalciteCanonicalObjectFactory(TimeDimensionMap timeDimensions, Set<String> hotBatchPaths) {
        this(timeDimensions, hotBatchPaths, CacheTimeConstants.DEFAULT_CACHE_STEP_SECONDS);
    }

    /**
     * @param storageStepSeconds the fixed grain buckets are stored at; a time-series identity is
     *                           normalised to it so every display step shares one bucket chain. It must
     *                           equal the warmer's {@code fixedStepSeconds}.
     */
    public CalciteCanonicalObjectFactory(TimeDimensionMap timeDimensions, Set<String> hotBatchPaths,
                                         int storageStepSeconds) {
        if (storageStepSeconds <= 0) throw new IllegalArgumentException("storage step must be positive");
        this.configuredTimeDimensions = java.util.Objects.requireNonNull(timeDimensions);
        this.hotBatchPaths = hotBatchPaths == null ? null : Set.copyOf(hotBatchPaths);
        this.storageStepSeconds = storageStepSeconds;
    }

    private final SelectAggregateExtractor selectAggregateExtractor = new SelectAggregateExtractor();
    private final AggregateNormalizer aggregateNormalizer = new AggregateNormalizer();
    private final SqlCacheabilityGuard cacheabilityGuard = new SqlCacheabilityGuard();
    private final CanonicalTimeSeriesAnalyzer timeSeriesAnalyzer = new CanonicalTimeSeriesAnalyzer();

    public CanonicalQueryObject extractCanonicalObjectFromSql(String sql) {
        return extractCanonicalObjectFromSql(sql, configuredTimeDimensions);
    }

    public CanonicalQueryObject extractCanonicalObjectFromSql(String sql, TimeDimensionMap timeDimensionMap) {
        String flattenedSql = CacheQueryFlattener.flatten(sql);
        ParsedSqlQuery parsed = parse(flattenedSql);
        SqlSelect select = parsed.select();
        cacheabilityGuard.validate(parsed.root(), select, timeDimensionMap);

        List<String> groupBy = extractGroupBy(select);
        SelectAggregates aggregates = selectAggregateExtractor.extract(select);
        List<String> projectionSignature = CanonicalSqlSignatures.projection(select);
        List<String> logicSignature = CanonicalSqlSignatures.logic(select);
        List<OrderByClause> orderBy = extractOrderBy(parsed);
        if (!hasMergeableProjection(parsed, timeDimensionMap, groupBy, orderBy)) {
            logicSignature.add("UNSUPPORTED_MERGE_SHAPE");
        }

        CanonicalTimeRangeExtraction timeExtraction =
                timeSeriesAnalyzer.extractTimeRangeAndFilters(select, timeDimensionMap);
        if (timeExtraction.timeRange().isEmpty()) {
            throw new UnsupportedSqlException("query has no extractable time range; bypassing cache");
        }

        CanonicalTimeSeriesShape shape = timeSeriesAnalyzer.detectTimeSeries(select, timeDimensionMap);

        // Identity uses one canonical storage step; the requested display step stays in metadata.
        if (shape.isTimeSeries() && shape.userStepSeconds().isPresent()) {
            groupBy = select.getGroup().stream().map(node -> CalciteSql.unparse(
                    TimeStepNormalizer.bucketOutput(node, timeDimensionMap, storageStepSeconds))).toList();
            projectionSignature = select.getSelectList().stream().map(node -> CalciteSql.unparse(
                    TimeStepNormalizer.bucketOutput(node, timeDimensionMap, storageStepSeconds))).toList();
        }

        List<String> outputGroupNames = resolveOutputGroupNames(select, groupBy);
        NormalizedAggregates normalized = aggregateNormalizer.normalize(aggregates.calls());

        HashComponents hashComponents = HashComponents.builder()
                .groupBy(new ArrayList<>(new TreeSet<>(outputGroupNames)))
                .aggregates(normalized.normalizedForHash())
                .filters(timeExtraction.filters())
                .step(0)
                .build();

        QueryMetadata metadata = QueryMetadata.builder()
                .isTimeSeries(shape.isTimeSeries())
                .stalenessToleranceMillis(0L)
                .originalAggregates(normalized.originalAggregates())
                .compositeAliases(aggregates.compositeAliases())
                .userStepSeconds(shape.userStepSeconds())
                .preserveRawTimeSeries(shape.preserveRawTimeSeries())
                .aggregateSpecs(aggregates.specifications())
                .measureAggregates(aggregates.combineFunctions())
                .compositeFormulas(aggregates.formulas())
                .usesHotBatch(hotBatchPaths == null || touchesHotBatch(select.getFrom()))
                .build();

        PostProcessing postProcessing = new PostProcessing(extractLimit(parsed), orderBy);

        var sources = CanonicalSqlSignatures.sources(select);
        String bucketSql = flattenedSql;
        if (!flattenedSql.equals(sql)) {
            SqlSelect grouped = CacheQueryFlattener.groupingSetInput(parse(sql).select());
            if (grouped != null) {
                sources.add("GROUPING SETS " + CalciteSql.unparse(grouped.getGroup()));
                bucketSql = sql;
            }
        }
        return CanonicalQueryObject.builder()
                .hashComponents(hashComponents)
                .bucketLayout(logicSignature.isEmpty() ? BucketLayoutCompiler.compile(
                        select, groupBy, hashComponents, timeDimensionMap, storageStepSeconds)
                        : BucketLayout.ORIGINAL)
                .timeRange(timeExtraction.timeRange().orElseThrow())
                .postProcessing(postProcessing)
                .metadata(metadata)
                .physicalSql(bucketSql)
                .sourceSignature(sources)
                .projectionSignature(projectionSignature)
                .logicSignature(logicSignature)
                .outputColumns(select.getSelectList().stream().map(SqlTrees::outputName).toList())
                .originalPhysicalSql(sql)
                .build();
    }

    private List<String> resolveOutputGroupNames(SqlSelect select, List<String> groupBy) {
        List<String> outputGroupNames = new ArrayList<>(groupBy);
        // The first matching projection supplies the dimension name carried by Spark's frame.
        for (int index = 0; index < outputGroupNames.size(); index++) {
            String group = outputGroupNames.get(index);
            for (SqlNode item : select.getSelectList()) {
                SqlNode expression = SqlTrees.stripAlias(item);
                if (expression instanceof SqlIdentifier && CalciteSql.unparse(expression).equals(group)) {
                    outputGroupNames.set(index, SqlTrees.outputName(item));
                    break;
                }
            }
        }
        return outputGroupNames;
    }

    private boolean touchesHotBatch(SqlNode source) {
        if (source instanceof SqlIdentifier identifier) {
            return identifier.names.size() == 2 && identifier.names.get(0).equalsIgnoreCase("delta")
                    && hotBatchPaths.contains(identifier.names.get(1));
        }
        if (source instanceof SqlCall call) {
            return call.getOperandList().stream()
                    .filter(java.util.Objects::nonNull).anyMatch(this::touchesHotBatch);
        }
        return false;
    }

    private boolean hasMergeableProjection(ParsedSqlQuery parsed, TimeDimensionMap dimensions,
                                           List<String> grouped, List<OrderByClause> orderBy) {
        SqlSelect select = parsed.select();
        if ((parsed.orderBy() != null && parsed.orderBy().offset != null) || select.getOffset() != null) {
            return false;
        }
        if (orderBy.stream().anyMatch(order -> order.expression().isPresent())) {
            return false;
        }
        Set<String> projectedGroups = new HashSet<>();
        for (SqlNode item : select.getSelectList()) {
            SqlNode expression = SqlTrees.stripAlias(item);
            String alias = expression == item ? null : SqlTrees.outputName(item);
            if (AverageIngredients.isReservedName(SqlTrees.outputName(item))) {
                return false;
            }
            if (expression instanceof SqlBasicCall call && SqlTrees.isAggregateCall(call)) {
                if (call.getFunctionQuantifier() != null) {
                    return false;
                }
                // AVG is rebuilt from renamed SUM/COUNT ingredients; only an explicit alias keeps the
                // cached and direct result schemas identical.
                if (GapQueryBuilder.isAverageCall(call) && (alias == null || call.operandCount() != 1)) {
                    return false;
                }
                continue;
            }
            if (alias != null && isMergeableMeasureExpression(expression) && !(expression instanceof SqlIdentifier)) {
                continue;
            }
            String rendered = CalciteSql.unparse(expression);
            if (!grouped.contains(rendered)) {
                return false;
            }
            if (!(expression instanceof SqlIdentifier) && !isAliasedTimeBucket(expression, alias, dimensions)) {
                return false;
            }
            projectedGroups.add(rendered);
        }
        return projectedGroups.containsAll(grouped);
    }

    private boolean isAliasedTimeBucket(SqlNode expression, String alias, TimeDimensionMap dimensions) {
        return CanonicalTimeSeriesAnalyzer.floorBucketStep(expression, dimensions).isPresent()
                && alias != null && dimensions.isTimeColumn(alias);
    }

    private boolean isMergeableMeasureExpression(SqlNode expression) {
        var pending = new java.util.ArrayDeque<SqlNode>();
        pending.push(expression);
        while (!pending.isEmpty()) {
            SqlNode node = pending.pop();
            if (node instanceof SqlBasicCall call) {
                if (SqlTrees.isAggregateCall(call)) {
                    if (call.getFunctionQuantifier() != null || call.operandCount() != 1) return false;
                } else {
                    if (!SqlTrees.ARITHMETIC.contains(call.getKind())) return false;
                    pending.addAll(call.getOperandList());
                }
            } else if (SqlNumericLiteralValue.asLong(node) == null) {
                return false;
            }
        }
        return true;
    }

    // --- parsing ---------------------------------------------------------------------------------

    private ParsedSqlQuery parse(String sql) {
        SqlNode node = CalciteSql.parseQuery(sql);
        if (node instanceof SqlOrderBy orderBy && orderBy.query instanceof SqlSelect select) {
            return new ParsedSqlQuery(select, orderBy);
        }
        if (node instanceof SqlSelect select) {
            return new ParsedSqlQuery(select, null);
        }
        throw new UnsupportedSqlException("only a simple SELECT can be canonicalised, got: "
                + node.getKind());
    }

    private List<String> extractGroupBy(SqlSelect select) {
        SqlNodeList group = select.getGroup();
        if (group == null) {
            return new ArrayList<>();
        }
        return group.stream()
                .map(CalciteSql::unparse)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private Optional<Integer> extractLimit(ParsedSqlQuery parsed) {
        SqlNode fetch = parsed.fetch();
        if (fetch == null) {
            return Optional.empty();
        }
        Long value = SqlNumericLiteralValue.asLong(fetch);
        if (value == null || value < 0 || value > Integer.MAX_VALUE) {
            throw new UnsupportedSqlException("LIMIT/FETCH must be a non-negative 32-bit integer literal");
        }
        return Optional.of(value.intValue());
    }

    private List<OrderByClause> extractOrderBy(ParsedSqlQuery parsed) {
        SqlNodeList orderList = parsed.orderList();
        if (orderList == null) {
            return new ArrayList<>();
        }
        return orderList.stream()
                .map(this::orderByClause)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private OrderByClause orderByClause(SqlNode element) {
        boolean ascending = true;
        Boolean nullsFirst = null;
        SqlNode current = element;
        boolean unwrapping = true;
        while (unwrapping) {
            switch (current.getKind()) {
                case DESCENDING -> {
                    ascending = false;
                    current = ((SqlBasicCall) current).operand(0);
                }
                case NULLS_FIRST -> {
                    nullsFirst = true;
                    current = ((SqlBasicCall) current).operand(0);
                }
                case NULLS_LAST -> {
                    nullsFirst = false;
                    current = ((SqlBasicCall) current).operand(0);
                }
                default -> unwrapping = false;
            }
        }
        boolean resolvedNullsFirst = nullsFirst == null ? ascending : nullsFirst;
        if (current instanceof SqlIdentifier identifier) {
            return OrderByClause.forColumn(SqlTrees.lastName(identifier), ascending, resolvedNullsFirst);
        }
        return OrderByClause.forExpression(CalciteSql.unparse(current), ascending, resolvedNullsFirst);
    }

}
