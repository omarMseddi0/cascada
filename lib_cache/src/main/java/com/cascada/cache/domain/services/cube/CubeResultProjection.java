package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubeOperation;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.services.merge.IntStableSort;
import com.cascada.cache.domain.services.merge.SparkValues;

/** All measures share row ids. Rank those ids directly and materialize only selected rows. */
final class CubeResultProjection {
    private final ExactCubeQuery query;
    private final ResultFrame frame;
    private final int sum;
    private final int count;
    private final int[] inputs;
    private final int[] order;

    CubeResultProjection(ExactCubeQuery query, ResultFrame frame) {
        this.query = query;
        this.frame = frame;
        sum = measureIndex(CubeMeasure.SUM);
        count = measureIndex(CubeMeasure.COUNT);
        inputs = query.projections().stream().mapToInt(p -> switch (p.operation()) {
            case KEY -> query.grain().indexOf(p.column());
            case SUM, AVG -> sum;
            case COUNT -> count;
        }).toArray();
        var labels = query.projections().stream().map(p -> p.label()).toList();
        order = query.order().stream().mapToInt(sort -> labels.indexOf(sort.label())).toArray();
    }

    private int measureIndex(CubeMeasure measure) {
        return query.measures().contains(measure) ? frame.columnIndex(measure.stateLabel()) : -1;
    }

    ResultFrame finish() {
        int presence = frame.columnIndex("cube_rows");
        int rows = frame.rowCount();
        int size = query.limit() == null ? rows : Math.min(rows, query.limit());
        var output = ResultFrame.builder().expectedRows(size);
        for (int i = 0; i < inputs.length; i++) {
            var projection = query.projections().get(i);
            output.column(projection.label(), projection.operation() == CubeOperation.AVG
                    ? ColumnType.DOUBLE : frame.columnTypeAt(inputs[i]));
        }
        // Validate every group, including those that ORDER BY or LIMIT will discard.
        for (int row = 0; row < rows; row++) {
            if ((row & 1023) == 0) QueryCancellation.requireCurrentActive();
            long population = frame.longAt(row, presence);
            ExactCubeState.checkPopulation(population);
            if ((count >= 0 && (frame.isNullAt(row, count) || frame.longAt(row, count) != population))
                    || (sum >= 0 && frame.isNullAt(row, sum) != (population == 0))) {
                throw new IllegalStateException("inconsistent cube measure population");
            }
        }
        // Retain the existing cube heap/full-sort crossover and use primitive row ids for both.
        int ranked = size <= rows / 4 ? size : rows;
        int[] selected = order.length == 0 ? null : IntStableSort.select(rows, ranked, true, this::compare);
        for (int i = 0; i < size; i++) {
            if ((i & 1023) == 0) QueryCancellation.requireCurrentActive();
            int row = selected == null ? i : selected[i];
            for (int column = 0; column < inputs.length; column++) {
                if (query.projections().get(column).operation() != CubeOperation.AVG) {
                    output.appendCell(frame, row, inputs[column]);
                } else if (frame.isNullAt(row, sum)) {
                    output.appendNull();
                } else {
                    output.appendDouble(average(row));
                }
            }
        }
        return output.build();
    }

    private double average(int row) {
        return (double) frame.longAt(row, sum) / frame.longAt(row, count);
    }

    private int compare(int left, int right) {
        for (int i = 0; i < order.length; i++) {
            int projection = order[i];
            int column = inputs[projection];
            var sort = query.order().get(i);
            boolean a = frame.isNullAt(left, column);
            boolean b = frame.isNullAt(right, column);
            if (a != b) return a == sort.nullsFirst() ? -1 : 1;
            if (a) continue;
            int result = query.projections().get(projection).operation() == CubeOperation.AVG
                    ? Double.compare(average(left), average(right))
                    : switch (frame.columnTypeAt(column)) {
                        case LONG -> Long.compare(frame.longAt(left, column), frame.longAt(right, column));
                        case STRING -> SparkValues.compareStrings(frame.stringAt(left, column), frame.stringAt(right, column));
                        default -> throw new IllegalStateException("unsupported cube sort key");
                    };
            if (result != 0) return sort.descending() ? -result : result;
        }
        return Integer.compare(left, right);
    }
}
