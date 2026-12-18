package com.cascada.cache.domain.services.merge;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.merge.AverageColumn;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.frame.ResultFrameBuilder;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Rebuilds {@code AVG(x) AS alias} from merged SUM, COUNT and {@code typeof(x)} ingredients with
 * Spark's result rules: DOUBLE for integral and floating input, and for {@code decimal(p,s)} input a
 * {@code decimal(p+4,s+4)} computed as Spark does — the sum (scale s) divided by the count as
 * {@code decimal(20,0)}, rounded HALF_UP to Spark's division scale and then to the result scale.
 * A COUNT of zero yields NULL, as in SQL.
 */
public final class SparkAverage {

    private static final Pattern DECIMAL_TYPE = Pattern.compile("decimal\\((\\d+),\\s*(\\d+)\\)");
    private static final int MAX_PRECISION = 38;
    private static final int MINIMUM_ADJUSTED_SCALE = 6;
    /** Spark's Decimal division keeps MAX_SCALE + 1 digits before the result type is applied. */
    private static final int DIVISION_WORKING_SCALE = MAX_PRECISION + 1;
    /** COUNT is cast to decimal(20,0) before the division. */
    private static final int COUNT_PRECISION = 20;

    private SparkAverage() {
    }

    /** Keep native averages together if even one group cannot be reconstructed bit for bit. */
    public static ResultFrame compactBucket(ResultFrame frame) {
        boolean hasNative = false;
        for (String name : frame.columnNames()) {
            if (!AverageIngredients.isNativeColumn(name)) continue;
            hasNative = true;
            String alias = AverageIngredients.nativeAlias(name);
            int sum = frame.columnIndex(AverageIngredients.sumColumn(alias));
            int count = frame.columnIndex(AverageIngredients.countColumn(alias));
            int average = frame.columnIndex(name);
            if (frame.columnTypeAt(sum) != ColumnType.LONG || frame.columnTypeAt(average) != ColumnType.DOUBLE) {
                return frame;
            }
            for (int row = 0; row < frame.rowCount(); row++) {
                QueryCancellation.requireCurrentActive();
                long present = frame.longAt(row, count);
                if (present == 0) {
                    if (!frame.isNullAt(row, average)) return frame;
                } else if (frame.isNullAt(row, sum) || frame.isNullAt(row, average)
                        || Double.compare((double) frame.longAt(row, sum) / present, frame.doubleAt(row, average)) != 0) {
                    return frame;
                }
            }
        }
        if (!hasNative) return frame;
        var columns = frame.columnNames().stream().filter(name -> !AverageIngredients.isNativeColumn(name)).toList();
        return frame.project(columns, columns);
    }

    /** Replaces each alias's three ingredient columns with the alias, at the SUM column's position. */
    public static ResultFrame finish(ResultFrame merged, List<String> aliases) {
        if (aliases.isEmpty()) {
            return merged;
        }
        Map<Integer, AverageColumn> averageAtSumColumn = new HashMap<>();
        Set<Integer> droppedColumns = new HashSet<>();
        for (String alias : aliases) {
            int typeColumn = merged.columnIndex(AverageIngredients.typeColumn(alias));
            String inputType = inputType(merged, typeColumn);
            int sumColumn = merged.columnIndex(AverageIngredients.sumColumn(alias));
            AverageColumn average = AverageColumn.builder()
                    .alias(alias)
                    .sumColumn(sumColumn)
                    .countColumn(merged.columnIndex(AverageIngredients.countColumn(alias)))
                    .inputType(inputType)
                    .resultType(merged.rowCount() == 0
                            && merged.columnTypeAt(sumColumn) == ColumnType.DECIMAL
                            ? ColumnType.DECIMAL : resultType(inputType))
                    .build();
            averageAtSumColumn.put(average.sumColumn(), average);
            droppedColumns.add(average.countColumn());
            droppedColumns.add(typeColumn);
        }

        ResultFrameBuilder builder = ResultFrame.builder().expectedRows(merged.rowCount());
        List<Integer> outputColumns = new ArrayList<>();
        for (int column = 0; column < merged.columnNames().size(); column++) {
            if (droppedColumns.contains(column)) {
                continue;
            }
            outputColumns.add(column);
            AverageColumn average = averageAtSumColumn.get(column);
            if (average == null) {
                builder.column(merged.columnNames().get(column), merged.columnTypeAt(column));
            } else {
                builder.column(average.alias(), average.resultType());
            }
        }

        for (int row = 0; row < merged.rowCount(); row++) {
            for (int column : outputColumns) {
                AverageColumn average = averageAtSumColumn.get(column);
                if (average == null) {
                    builder.appendCell(merged, row, column);
                } else {
                    appendAverage(builder, merged, row, average);
                }
            }
        }
        return builder.build();
    }

    /**
     * The one rule every AVG reconstruction applies to its merged COUNT ingredient: a non-negative
     * integral count, exactly representable when it arrives as a DOUBLE (at most 2^53).
     */
    public static long exactCount(Object count) {
        if (count instanceof Long value) {
            if (value < 0) throw new IllegalArgumentException("AVG count ingredient cannot be negative");
            return value;
        }
        double value = ((Number) count).doubleValue();
        if (!Double.isFinite(value) || value < 0.0d || value > 9_007_199_254_740_992.0d
                || value != Math.rint(value)) {
            throw new IllegalArgumentException("AVG count ingredient is not an exactly representable count");
        }
        return (long) value;
    }

    /** {@code sum / count} as a DOUBLE AVG; NULL when either ingredient is NULL or the count is zero. */
    public static Double average(Object sum, Object count) {
        if (count == null) {
            return null;
        }
        long exactCount = exactCount(count);
        return sum == null || exactCount == 0 ? null : ((Number) sum).doubleValue() / exactCount;
    }

    private static void appendAverage(ResultFrameBuilder builder, ResultFrame merged, int row, AverageColumn average) {
        Object count = merged.valueAt(row, average.countColumn());
        appendAverage(builder, (Number) merged.valueAt(row, average.sumColumn()),
                count == null ? 0L : exactCount(count), average.resultType(), average.inputType());
    }

    /** Appends Spark's AVG of merged ingredients: NULL when the SUM is absent or the COUNT is zero. */
    static void appendAverage(ResultFrameBuilder builder, Number sum, long count, ColumnType resultType, String inputType) {
        if (count == 0 || sum == null) {
            builder.appendNull();
            return;
        }
        if (resultType == ColumnType.DECIMAL) {
            builder.appendDecimal(decimalAverage((BigDecimal) sum, count, inputType));
        } else {
            builder.appendDouble(sum.doubleValue() / count);
        }
    }

    /** Spark's AVG over decimal(p,s); null on overflow of decimal(p+4,s+4), as with ANSI mode off. */
    static BigDecimal decimalAverage(BigDecimal sum, long count, String inputType) {
        Matcher decimal = DECIMAL_TYPE.matcher(inputType);
        if (!decimal.matches()) throw new IllegalArgumentException("not a decimal type: " + inputType);
        int precision = Integer.parseInt(decimal.group(1));
        int scale = Integer.parseInt(decimal.group(2));
        int sumPrecision = Math.min(precision + 10, MAX_PRECISION);
        int resultPrecision = Math.min(precision + 4, MAX_PRECISION);
        int resultScale = Math.min(scale + 4, MAX_PRECISION);

        // Divide(decimal(sumPrecision, scale), decimal(20,0)) with spark.sql.decimalOperations.allowPrecisionLoss.
        int divisionScale = Math.max(MINIMUM_ADJUSTED_SCALE, scale + COUNT_PRECISION + 1);
        int divisionPrecision = sumPrecision - scale + divisionScale;
        if (divisionPrecision > MAX_PRECISION) {
            int integerDigits = divisionPrecision - divisionScale;
            divisionScale = Math.max(MAX_PRECISION - integerDigits, Math.min(divisionScale, MINIMUM_ADJUSTED_SCALE));
        }
        BigDecimal average = sum.divide(BigDecimal.valueOf(count), DIVISION_WORKING_SCALE, RoundingMode.HALF_UP)
                .setScale(divisionScale, RoundingMode.HALF_UP)
                .setScale(resultScale, RoundingMode.HALF_UP);
        return average.precision() - average.scale() > resultPrecision - resultScale ? null : average;
    }

    private static String inputType(ResultFrame merged, int typeColumn) {
        for (int row = 0; row < merged.rowCount(); row++) {
            if (!merged.isNullAt(row, typeColumn)) return merged.stringAt(row, typeColumn).toLowerCase(Locale.ROOT);
        }
        return "double";
    }

    static ColumnType resultType(String inputType) {
        if (DECIMAL_TYPE.matcher(inputType).matches()) return ColumnType.DECIMAL;
        return switch (inputType) {
            case "tinyint", "smallint", "int", "bigint", "float", "double" -> ColumnType.DOUBLE;
            default -> throw new IllegalArgumentException("AVG over " + inputType + " is not rebuilt from cache");
        };
    }
}
