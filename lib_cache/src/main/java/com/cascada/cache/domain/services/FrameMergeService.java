package com.cascada.cache.domain.services;

import com.cascada.cache.domain.models.frame.ColumnNames;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.frame.ResultFrameBuilder;
import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.CompositeArithmetic;
import com.cascada.cache.domain.models.query.OrderByClause;
import com.cascada.cache.domain.services.merge.AggregateFunctionResolver;
import com.cascada.cache.domain.services.merge.IntStableSort;
import com.cascada.cache.domain.services.merge.SparkAverage;
import com.cascada.cache.domain.services.merge.SparkValues;
import com.cascada.cache.domain.services.merge.TypedFrameAccumulator;
import com.cascada.cache.domain.services.merge.TypedFrameAggregator;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.IntBinaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Coordinates typed frame aggregation, AVG/composite reconstruction, and deferred post-processing. */
public final class FrameMergeService {

    private static final Pattern AVG_SPEC =
            Pattern.compile("(?i)AVG\\s*\\(\\s*([^)]+?)\\s*\\)(?:\\s+AS\\s+([A-Za-z_][A-Za-z0-9_]*))?");

    private final int fixedStepSeconds;
    private final String timeColumnName;
    private final int mergeWorkerCount;
    private final Executor mergeExecutor;
    private final Function<CanonicalQueryObject, Optional<CompositeArithmetic>> arithmetic;

    public FrameMergeService(int fixedStepSeconds, String timeColumnName) {
        this(fixedStepSeconds, timeColumnName, 1, Runnable::run);
    }

    /** Incremental merges split their groups across {@code mergeWorkerCount} partitions run on {@code mergeExecutor}. */
    public FrameMergeService(int fixedStepSeconds, String timeColumnName, int mergeWorkerCount, Executor mergeExecutor) {
        this(fixedStepSeconds, timeColumnName, mergeWorkerCount, mergeExecutor, query -> Optional.empty());
    }

    FrameMergeService(int fixedStepSeconds, String timeColumnName, int mergeWorkerCount, Executor mergeExecutor,
                      Function<CanonicalQueryObject, Optional<CompositeArithmetic>> arithmetic) {
        this.arithmetic = arithmetic;
        this.fixedStepSeconds = fixedStepSeconds;
        this.timeColumnName = timeColumnName;
        this.mergeWorkerCount = mergeWorkerCount;
        this.mergeExecutor = Objects.requireNonNull(mergeExecutor, "mergeExecutor");
    }

    /** Same ordered merge and final reconstruction, without retaining each completed input frame. */
    public IncrementalFrameMerge incremental(CanonicalQueryObject canonicalObject) {
        return new IncrementalFrameMerge(this, canonicalObject);
    }

    /** Batch form of {@link #incremental}: the same validation, aggregation and finishing. */
    public ResultFrame mergeAndReconstruct(List<ResultFrame> frames, CanonicalQueryObject canonicalObject) {
        if (frames.isEmpty()) {
            return ResultFrame.empty();
        }
        // Validate even zero-row partials. A schema mismatch must not be hidden just because the
        // mismatching cached frame happened to contain no rows for this particular bucket.
        TypedFrameAggregator.validateCompatibleSchemas(frames);
        IncrementalFrameMerge merge = incremental(canonicalObject);
        frames.forEach(merge::add);
        return merge.finish();
    }

    TypedFrameAccumulator createAccumulator(ResultFrame schema, CanonicalQueryObject canonicalObject) {
        List<String> dimensions = new ArrayList<>();
        boolean timeSeries = canonicalObject.metadata().isTimeSeries();
        if (timeSeries) {
            dimensions.add(timeColumnName);
        }
        dimensions.addAll(dimensionColumns(schema, canonicalObject, timeSeries));
        int step = timeSeries ? timeSeriesStep(canonicalObject) : fixedStepSeconds;
        return new TypedFrameAccumulator(schema, dimensions, resolvedFunctions(canonicalObject), timeColumnName, step,
                mergeWorkerCount, mergeExecutor);
    }

    ResultFrame finishMergedFrame(ResultFrame merged, CanonicalQueryObject canonicalObject) {
        List<String> averages = averageAliases(canonicalObject);
        // Cached AVG measures carry their own SUM/COUNT ingredients; the legacy SUM(col)/COUNT(col)
        // folding would otherwise also consume a user's explicit SUM(col) and COUNT(col) columns.
        ResultFrame reconstructed = averages.isEmpty()
                ? reconstructAverages(merged, canonicalObject)
                : SparkAverage.finish(merged, averages);
        return finishReconstructedFrame(reconstructed, canonicalObject);
    }

    /** Same answer as {@link #finishMergedFrame} over {@code accumulator.finish()}, without the ingredient frame. */
    ResultFrame finishAccumulatedFrame(TypedFrameAccumulator accumulator, CanonicalQueryObject canonicalObject) {
        List<String> averages = averageAliases(canonicalObject);
        ResultFrame reconstructed = averages.isEmpty()
                ? reconstructAverages(accumulator.finish(), canonicalObject)
                : accumulator.finishWithAverages(averages);
        return finishReconstructedFrame(reconstructed, canonicalObject);
    }

    private ResultFrame finishReconstructedFrame(ResultFrame reconstructed, CanonicalQueryObject canonicalObject) {
        ResultFrame composites = reconstructCompositeAliases(reconstructed, canonicalObject);
        return applyPostProcessing(composites, canonicalObject);
    }

    // --- composite aliases (e.g. SUM(a) + SUM(b) AS total_bytes) ---------------------------------


    /** Evaluates typed arithmetic plans after ingredient aggregation. SQL parsing belongs to lib_sql. */
    private ResultFrame reconstructCompositeAliases(ResultFrame frame, CanonicalQueryObject canonicalObject) {
        Map<String, String> compositeAliases = canonicalObject.metadata().compositeAliases();
        if (compositeAliases.isEmpty()) {
            return frame;
        }
        var semantics = arithmetic.apply(canonicalObject);
        Map<String, CompositeExpressionNode> formulas = new LinkedHashMap<>();
        compositeAliases.forEach((alias, formula) -> {
            if (!frame.columnNames().contains(alias)) {
                var compiled = canonicalObject.metadata().compositeFormulas().get(alias);
                if (compiled == null) {
                    throw new IllegalArgumentException("missing compiled composite formula " + alias);
                }
                formulas.put(alias, CompositeFrameExpression.bind(compiled, frame, semantics));
            }
        });
        if (formulas.isEmpty()) {
            return frame;
        }
        ResultFrameBuilder builder = ResultFrame.builder().expectedRows(frame.rowCount());
        for (String column : frame.columnNames()) {
            builder.column(column, frame.columnType(column));
        }
        formulas.forEach((alias, formula) -> builder.column(alias, formula.type()));
        for (int row = 0; row < frame.rowCount(); row++) {
            for (int column = 0; column < frame.columnNames().size(); column++) {
                builder.appendCell(frame, row, column);
            }
            for (CompositeExpressionNode formula : formulas.values()) {
                builder.appendValue(formula.value(frame, row));
            }
        }
        return builder.build();
    }

    private static String resolveColumn(String token, List<String> availableColumns) {
        return ColumnNames.resolve(token, availableColumns);
    }

    // --- time-series step -----------------------------------------------------------------------

    private int timeSeriesStep(CanonicalQueryObject canonicalObject) {
        // A raw GROUP BY ts is already at epoch-second granularity. Rounding it to the internal
        // storage step merges distinct SQL groups and changes their timestamps and aggregates.
        return canonicalObject.metadata().preserveRawTimeSeries()
                ? 1 : canonicalObject.userStepSeconds().orElse(fixedStepSeconds);
    }

    private Map<String, AggregateFunction> resolvedFunctions(CanonicalQueryObject canonicalObject) {
        Map<String, AggregateFunction> functions = new LinkedHashMap<>(
                AggregateFunctionResolver.fromAggregateSpecs(canonicalObject.metadata().aggregateSpecs()));
        // Original labels take precedence over normalized legacy specifications.
        functions.putAll(canonicalObject.metadata().measureAggregates());
        for (String alias : averageAliases(canonicalObject)) {
            functions.put(normalizedName(AverageIngredients.sumColumn(alias)), AggregateFunction.SUM);
            functions.put(normalizedName(AverageIngredients.countColumn(alias)), AggregateFunction.COUNT);
            functions.put(normalizedName(AverageIngredients.typeColumn(alias)), AggregateFunction.MINIMUM);
        }
        return functions;
    }

    private static List<String> averageAliases(CanonicalQueryObject canonicalObject) {
        List<String> aliases = new ArrayList<>();
        canonicalObject.metadata().measureAggregates().forEach((column, function) -> {
            if (function == AggregateFunction.AVERAGE) {
                aliases.add(column);
            }
        });
        return aliases;
    }

    private static String normalizedName(String column) {
        return ColumnNames.identity(column);
    }

    // --- AVG reconstruction ----------------------------------------------------------------------

    private ResultFrame reconstructAverages(ResultFrame frame, CanonicalQueryObject canonicalObject) {
        List<String> originalAggregates = canonicalObject.metadata().originalAggregates();
        if (originalAggregates.isEmpty() || frame.isEmpty()) {
            return frame;
        }

        Map<String, String> averageAliasToColumn = new LinkedHashMap<>();
        for (String aggregate : originalAggregates) {
            Matcher matcher = AVG_SPEC.matcher(aggregate);
            if (matcher.find()) {
                String column = matcher.group(1).trim();
                String alias = matcher.group(2) != null ? matcher.group(2) : "AVG(" + column + ")";
                averageAliasToColumn.put(alias, column);
            }
        }
        if (averageAliasToColumn.isEmpty()) {
            return frame;
        }

        java.util.Set<String> sumCountColumnsToDrop = new java.util.HashSet<>();
        Map<String, int[]> ingredients = new LinkedHashMap<>();
        for (var entry : averageAliasToColumn.entrySet()) {
            String sum = resolveColumn("SUM(" + entry.getValue() + ")", frame.columnNames());
            String count = resolveColumn("COUNT(" + entry.getValue() + ")", frame.columnNames());
            if (sum != null && count != null) {
                ingredients.put(entry.getKey(), new int[]{frame.columnIndex(sum), frame.columnIndex(count)});
                sumCountColumnsToDrop.add(sum);
                sumCountColumnsToDrop.add(count);
            }
        }

        // Re-project, dropping the SUM/COUNT ingredients now folded into the AVG alias.
        List<String> finalColumns = new ArrayList<>(frame.columnNames());
        finalColumns.addAll(averageAliasToColumn.keySet());
        finalColumns.removeIf(sumCountColumnsToDrop::contains);

        ResultFrameBuilder finalBuilder = ResultFrame.builder().expectedRows(frame.rowCount());
        for (String column : finalColumns) {
            ColumnType type = averageAliasToColumn.containsKey(column) ? ColumnType.DOUBLE : frame.columnType(column);
            finalBuilder.column(column, type);
        }
        int[] sourceColumns = finalColumns.stream().mapToInt(column ->
                frame.columnNames().contains(column) ? frame.columnIndex(column) : -1).toArray();
        for (int row = 0; row < frame.rowCount(); row++) {
            for (int column = 0; column < finalColumns.size(); column++) {
                int[] pair = ingredients.get(finalColumns.get(column));
                if (pair != null) {
                    finalBuilder.appendValue(SparkAverage.average(
                            frame.valueAt(row, pair[0]), frame.valueAt(row, pair[1])));
                } else if (sourceColumns[column] >= 0) {
                    finalBuilder.appendCell(frame, row, sourceColumns[column]);
                } else finalBuilder.appendNull();
            }
        }
        return finalBuilder.build();
    }

    // --- deferred ORDER BY / LIMIT ---------------------------------------------------------------

    private ResultFrame applyPostProcessing(ResultFrame frame, CanonicalQueryObject canonicalObject) {
        boolean hasProjection = !canonicalObject.outputColumns().isEmpty()
                && !canonicalObject.outputColumns().equals(frame.columnNames());
        if (frame.isEmpty()) {
            // The old post-processing path deliberately skipped ORDER BY validation for empty
            // frames, then applied projection. Keep that fallback behavior while fusing the copy.
            return hasProjection ? selectAndProject(frame, null, 0, canonicalObject, true) : frame;
        }
        List<OrderByClause> orderBy = canonicalObject.postProcessing().orderBy();
        if (orderBy.isEmpty() && canonicalObject.postProcessing().limit().isEmpty()) {
            // The merge already emits its deterministic group order. Rebuilding every row here when
            // there is no deferred SQL clause only adds map allocations. If projection is requested,
            // write those requested columns directly into the result frame.
            return hasProjection
                    ? selectAndProject(frame, null, frame.rowCount(), canonicalObject, true)
                    : frame;
        }
        int limit = Math.min(frame.rowCount(), canonicalObject.postProcessing().limit().orElse(frame.rowCount()));
        int[] sortColumns = new int[orderBy.size()];
        for (int index = 0; index < orderBy.size(); index++) {
            OrderByClause clause = orderBy.get(index);
            if (clause.column().isEmpty()) {
                throw new IllegalArgumentException("expression ordering requires direct execution");
            }
            String column = clause.column().get();
            String resolved = frame.columnNames().contains(column) ? column : resolveColumn(column, frame.columnNames());
            if (resolved == null) {
                throw new IllegalArgumentException("ORDER BY column is absent from the result: " + column);
            }
            sortColumns[index] = frame.columnIndex(resolved);
        }
        IntBinaryOperator comparator = (left, right) -> {
            for (int index = 0; index < orderBy.size(); index++) {
                OrderByClause clause = orderBy.get(index);
                int column = sortColumns[index];
                boolean leftIsNull = column < 0 || frame.isNullAt(left, column);
                boolean rightIsNull = column < 0 || frame.isNullAt(right, column);
                int compared;
                if (leftIsNull || rightIsNull) {
                    compared = leftIsNull == rightIsNull ? 0
                            : (leftIsNull ? -1 : 1) * (clause.nullsFirst() ? 1 : -1);
                } else {
                    compared = switch (frame.columnTypeAt(column)) {
                        case LONG -> Long.compare(frame.longAt(left, column), frame.longAt(right, column));
                        case DOUBLE -> Double.compare(frame.doubleAt(left, column), frame.doubleAt(right, column));
                        case STRING -> SparkValues.compareStrings(
                                frame.stringAt(left, column), frame.stringAt(right, column));
                        case DECIMAL -> ((java.math.BigDecimal) frame.valueAt(left, column))
                                .compareTo((java.math.BigDecimal) frame.valueAt(right, column));
                    };
                    if (!clause.ascending()) {
                        compared = -compared;
                    }
                }
                if (compared != 0) {
                    return compared;
                }
            }
            return Integer.compare(left, right); // Stable SQL ties retain merge group order.
        };
        int[] selectedRows = new int[limit];
        if (limit > 0 && !orderBy.isEmpty() && limit < frame.rowCount()) {
            // Keep a bounded heap with the worst selected row at the root.
            int heapSize = 0;
            for (int row = 0; row < frame.rowCount(); row++) {
                if (heapSize < limit) {
                    int slot = heapSize++;
                    while (slot > 0) {
                        int parent = (slot - 1) >>> 1;
                        if (comparator.applyAsInt(row, selectedRows[parent]) <= 0) {
                            break;
                        }
                        selectedRows[slot] = selectedRows[parent];
                        slot = parent;
                    }
                    selectedRows[slot] = row;
                } else if (comparator.applyAsInt(row, selectedRows[0]) < 0) {
                    int slot = 0;
                    while (slot < heapSize / 2) {
                        int child = slot * 2 + 1;
                        if (child + 1 < heapSize && comparator.applyAsInt(selectedRows[child + 1], selectedRows[child]) > 0) {
                            child++;
                        }
                        if (comparator.applyAsInt(row, selectedRows[child]) >= 0) {
                            break;
                        }
                        selectedRows[slot] = selectedRows[child];
                        slot = child;
                    }
                    selectedRows[slot] = row;
                }
            }
            IntStableSort.sort(selectedRows, comparator);
        } else if (limit > 0) {
            for (int row = 0; row < limit; row++) {
                selectedRows[row] = row;
            }
            if (!orderBy.isEmpty()) {
                IntStableSort.sort(selectedRows, comparator);
            }
        }

        return selectAndProject(frame, selectedRows, limit, canonicalObject, hasProjection);
    }

    /** Writes selected rows and projected columns in one pass after sorting has used the full frame. */
    private ResultFrame selectAndProject(ResultFrame frame, int[] rows, int rowCount,
                                         CanonicalQueryObject canonicalObject, boolean hasProjection) {
        List<String> frameColumns = frame.columnNames();
        List<String> outputColumns = canonicalObject.outputColumns();
        int[] sourceColumns = null;
        int outputColumnCount = frameColumns.size();
        if (hasProjection) {
            sourceColumns = outputColumns.stream().mapToInt(name -> {
                String resolved = resolveColumn(name, frameColumns);
                if (resolved == null) {
                    throw new IllegalArgumentException("missing output column " + name);
                }
                return frame.columnIndex(resolved);
            }).toArray();
            outputColumnCount = sourceColumns.length;
        }

        ResultFrameBuilder builder = ResultFrame.builder().expectedRows(rowCount);
        for (int outputColumn = 0; outputColumn < outputColumnCount; outputColumn++) {
            int sourceColumn = sourceColumns == null ? outputColumn : sourceColumns[outputColumn];
            String name = hasProjection ? outputColumns.get(outputColumn) : frameColumns.get(sourceColumn);
            // Spark names bare aggregates from the analyzed expression. An explicit
            // AS alias, on the other hand, is part of the requested output schema.
            if (hasProjection && canonicalObject.metadata().measureAggregates().containsKey(name)
                    && canonicalObject.metadata().aggregateSpecs().contains(name)) {
                name = frameColumns.get(sourceColumn);
            }
            builder.column(name, frame.columnTypeAt(sourceColumn));
        }
        for (int outputRow = 0; outputRow < rowCount; outputRow++) {
            int sourceRow = rows == null ? outputRow : rows[outputRow];
            for (int outputColumn = 0; outputColumn < outputColumnCount; outputColumn++) {
                int sourceColumn = sourceColumns == null ? outputColumn : sourceColumns[outputColumn];
                builder.appendCell(frame, sourceRow, sourceColumn);
            }
        }
        return builder.build();
    }

    // --- helpers ---------------------------------------------------------------------------------

    private List<String> dimensionColumns(ResultFrame frame, CanonicalQueryObject canonicalObject,
                                          boolean isTimeSeries) {
        List<String> dimensions = new ArrayList<>();
        for (String groupByColumn : canonicalObject.hashComponents().groupBy()) {
            String resolved = resolveColumn(groupByColumn, frame.columnNames());
            if (resolved != null && !(isTimeSeries && resolved.equalsIgnoreCase(timeColumnName))) {
                dimensions.add(resolved);
            }
        }
        return dimensions;
    }
}
