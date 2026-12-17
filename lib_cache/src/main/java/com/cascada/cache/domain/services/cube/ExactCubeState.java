package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.exceptions.CubePopulationBoundException;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cube.CubeKeyFilter;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.FrameColumnReader;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.services.merge.TypedFrameAccumulator;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

/** Checked integral state reduced using the normal bucket merge workers. */
final class ExactCubeState {
    // At this count, all intermediate sums of signed 32-bit inputs are exact as doubles.
    private static final long MAX_PRESENT = 1L << 22;
    private static final String PRESENCE_COLUMN = "cube_rows";

    private final ExactCubeQuery query;
    private final boolean independent;
    private final int workers;
    private final Executor mergeExecutor;
    private final List<String> dimensions;
    private final Map<List<CubeMeasure>, TypedFrameAccumulator> accumulators = new HashMap<>();

    ExactCubeState(ExactCubeQuery query, boolean independent, int workers, Executor mergeExecutor) {
        this.query = query;
        this.independent = independent;
        this.workers = workers;
        this.mergeExecutor = mergeExecutor;
        this.dimensions = IntStream.range(0, query.grain().size())
                .mapToObj(index -> "cube_k" + index).toList();
    }

    void add(ResultFrame frame, List<String> grain, List<String> keyColumns, String presenceColumn,
             Map<CubeMeasure, String> valueColumns, List<CubeKeyFilter> filters) {
        if (frame.hasLossyStrings()) throw new IllegalStateException("lossy cube input");
        var sourceKeys = query.grain().stream().map(key -> keyColumns.get(grain.indexOf(key))).toList();
        IntPredicate keep = filters.isEmpty() ? null : predicate(frame, grain, keyColumns, filters);
        if (independent) {
            for (var measure : valueColumns.keySet()) {
                accumulate(frame, sourceKeys, presenceColumn, valueColumns, List.of(measure), keep);
            }
        } else {
            if (!valueColumns.keySet().equals(query.measures())) throw new IllegalStateException("missing shared measure");
            accumulate(frame, sourceKeys, presenceColumn, valueColumns, query.measures().stream().sorted().toList(), keep);
        }
    }

    private void accumulate(ResultFrame frame, List<String> sourceKeys, String presenceColumn,
                            Map<CubeMeasure, String> valueColumns, List<CubeMeasure> measures, IntPredicate keep) {
        var inputs = new ArrayList<>(sourceKeys);
        inputs.add(presenceColumn);
        var outputs = new ArrayList<>(dimensions);
        outputs.add(PRESENCE_COLUMN);
        for (CubeMeasure measure : measures) {
            inputs.add(valueColumns.get(measure));
            outputs.add(measure.stateLabel());
        }
        ResultFrame selected = frame.project(inputs, outputs);
        var accumulator = accumulators.get(measures);
        if (accumulator == null) {
            var functions = new HashMap<String, AggregateFunction>();
            functions.put(PRESENCE_COLUMN, AggregateFunction.SUM);
            measures.forEach(measure -> functions.put(measure.stateLabel(), AggregateFunction.SUM));
            accumulator = new TypedFrameAccumulator(selected, dimensions, functions, null, 1, workers, mergeExecutor);
            accumulators.put(measures, accumulator);
        }
        accumulator.accept(selected, keep);
    }

    private static IntPredicate predicate(ResultFrame frame, List<String> grain, List<String> keys,
                                          List<CubeKeyFilter> filters) {
        var columns = new FrameColumnReader[filters.size()];
        long[] literals = new long[filters.size()];
        for (int i = 0; i < filters.size(); i++) {
            var filter = filters.get(i);
            columns[i] = frame.columnReader(frame.columnIndex(keys.get(grain.indexOf(filter.column()))));
            if (filter.operator().isIntegralComparison()) literals[i] = Long.parseLong(filter.literal());
        }
        return row -> {
            for (int i = 0; i < columns.length; i++) {
                var filter = filters.get(i);
                var column = columns[i];
                boolean missing = column.isNullAt(row);
                boolean matches = switch (filter.operator()) {
                    case IS_NULL -> missing;
                    case IS_NOT_NULL -> !missing;
                    case STRING_EQUALS -> !missing && filter.literal().equals(column.stringValue(row));
                    default -> !missing && filter.operator().matchesInteger(column.longValue(row), literals[i]);
                };
                if (!matches) return false;
            }
            return true;
        };
    }

    ResultFrame finish() {
        ResultFrame merged;
        if (independent) {
            // Each measure may cover different intervals. Align only after reducing
            // both to the requested grain, using typed key order instead of boxed maps.
            var sums = accumulators.get(List.of(CubeMeasure.SUM)).finish();
            var counts = accumulators.get(List.of(CubeMeasure.COUNT)).finish();
            merged = align(sums, counts);
        } else {
            merged = accumulators.values().iterator().next().finishUnordered();
        }
        if (merged.isEmpty() && dimensions.isEmpty()) merged = emptyScalar();
        return new CubeResultProjection(query, merged).finish();
    }

    private ResultFrame emptyScalar() {
        var builder = ResultFrame.builder().column(PRESENCE_COLUMN, ColumnType.LONG);
        for (var measure : query.measures()) builder.column(measure.stateLabel(), ColumnType.LONG);
        builder.appendLong(0);
        for (var measure : query.measures()) {
            if (measure == CubeMeasure.COUNT) builder.appendLong(0);
            else builder.appendNull();
        }
        return builder.build();
    }

    private ResultFrame align(ResultFrame sums, ResultFrame counts) {
        if (sums.rowCount() != counts.rowCount()) throw new IllegalStateException("different cube groups");
        var output = ResultFrame.builder().expectedRows(sums.rowCount());
        for (String key : dimensions) output.column(key, sums.columnType(key));
        output.column(PRESENCE_COLUMN, ColumnType.LONG)
                .column(CubeMeasure.SUM.stateLabel(), ColumnType.LONG)
                .column(CubeMeasure.COUNT.stateLabel(), ColumnType.LONG);
        int presence = sums.columnIndex(PRESENCE_COLUMN);
        int countPresence = counts.columnIndex(PRESENCE_COLUMN);
        int sum = sums.columnIndex(CubeMeasure.SUM.stateLabel());
        int count = counts.columnIndex(CubeMeasure.COUNT.stateLabel());
        for (int row = 0; row < sums.rowCount(); row++) {
            if ((row & 1023) == 0) QueryCancellation.requireCurrentActive();
            for (int key = 0; key < dimensions.size(); key++) {
                if (!sameKey(sums, counts, row, key)) throw new IllegalStateException("misaligned cube keys");
                output.appendCell(sums, row, key);
            }
            if (sums.longAt(row, presence) != counts.longAt(row, countPresence))
                throw new IllegalStateException("different cube populations");
            output.appendCell(sums, row, presence).appendCell(sums, row, sum).appendCell(counts, row, count);
        }
        return output.build();
    }

    private static boolean sameKey(ResultFrame a, ResultFrame b, int row, int key) {
        if (a.columnTypeAt(key) != b.columnTypeAt(key)) return false;
        if (a.isNullAt(row, key) || b.isNullAt(row, key)) return a.isNullAt(row, key) == b.isNullAt(row, key);
        return switch (a.columnTypeAt(key)) {
            case LONG -> a.longAt(row, key) == b.longAt(row, key);
            case STRING -> a.stringAt(row, key).equals(b.stringAt(row, key));
            default -> throw new IllegalStateException("unsupported group key");
        };
    }

    static void checkPopulation(long count) {
        if (count < 0 || count > MAX_PRESENT) throw new CubePopulationBoundException(count);
    }
}
