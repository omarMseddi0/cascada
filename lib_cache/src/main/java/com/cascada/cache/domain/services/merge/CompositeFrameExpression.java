package com.cascada.cache.domain.services.merge;

import com.cascada.cache.domain.models.frame.ColumnNames;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.query.ArithmeticOperator;
import com.cascada.cache.domain.models.query.CompositeArithmetic;
import com.cascada.cache.domain.models.query.CompositeFormula;
import com.cascada.cache.domain.models.query.FormulaBinary;
import com.cascada.cache.domain.models.query.FormulaColumn;
import com.cascada.cache.domain.models.query.FormulaLiteral;
import java.util.Optional;

/** Binds a SQL-adapter-compiled arithmetic plan once to a frame schema. Does not parse SQL. */
final class CompositeFrameExpression {
    private CompositeFrameExpression() {}

    static CompositeExpressionNode bind(CompositeFormula formula, ResultFrame schema,
                                        Optional<CompositeArithmetic> semantics) {
        return switch (formula) {
            case FormulaLiteral literal -> literal(literal.value());
            case FormulaBinary binary -> binary(binary.operator(), bind(binary.left(), schema, semantics),
                    bind(binary.right(), schema, semantics), semantics);
            case FormulaColumn column -> column(column.name(), schema,
                    semantics.map(info -> info.intColumns().contains(column.name())).orElse(false));
        };
    }

    private static CompositeExpressionNode column(String name, ResultFrame schema, boolean int32) {
        String columnName = ColumnNames.resolve(name, schema.columnNames());
        if (columnName == null) throw new IllegalArgumentException("missing composite ingredient " + name);
        int resolved = schema.columnIndex(columnName);
        ColumnType type = schema.columnTypeAt(resolved);
        if (type == ColumnType.STRING) throw new IllegalArgumentException("non-numeric composite operand");
        return new CompositeExpressionNode() {
            public ColumnType type() { return type; }
            public boolean int32() { return int32; }
            public Number value(ResultFrame frame, int row) {
                return frame.isNullAt(row, resolved) ? null : (Number) frame.valueAt(row, resolved);
            }
        };
    }
    private static CompositeExpressionNode literal(long value) {
        return new CompositeExpressionNode() {
            public ColumnType type() { return ColumnType.LONG; }
            public boolean int32() { return (int) value == value; }
            public Number value(ResultFrame frame, int row) { return value; }
        };
    }
    private static CompositeExpressionNode binary(ArithmeticOperator operator, CompositeExpressionNode left,
                                                  CompositeExpressionNode right, Optional<CompositeArithmetic> semantics) {
        ColumnType type = left.type() == ColumnType.DECIMAL || right.type() == ColumnType.DECIMAL
                ? ColumnType.DECIMAL : operator == ArithmeticOperator.DIVIDE || left.type() == ColumnType.DOUBLE || right.type() == ColumnType.DOUBLE
                ? ColumnType.DOUBLE : ColumnType.LONG;
        if (type == ColumnType.DECIMAL)
            throw new IllegalArgumentException("decimal composite requires Spark precision/scale evaluation");
        boolean narrow = type == ColumnType.LONG && left.int32() && right.int32() && semantics.isPresent();
        boolean ansi = semantics.map(CompositeArithmetic::ansi).orElse(false);
        boolean checked = ansi || semantics.isEmpty();
        return new CompositeExpressionNode() {
            public ColumnType type() { return type; }
            public boolean int32() { return narrow; }
            public Number value(ResultFrame frame, int row) {
                Number a = left.value(frame, row), b = right.value(frame, row);
                if (a == null || b == null) return null;
                if (operator == ArithmeticOperator.DIVIDE && b.doubleValue() == 0) {
                    if (ansi) throw new ArithmeticException("division by zero");
                    return null;
                }
                if (type == ColumnType.LONG) {
                    long x = a.longValue(), y = b.longValue();
                    long result = switch (operator) {
                        case ADD -> checked ? Math.addExact(x, y) : x + y;
                        case SUBTRACT -> checked ? Math.subtractExact(x, y) : x - y;
                        case MULTIPLY -> checked ? Math.multiplyExact(x, y) : x * y;
                        default -> throw new IllegalArgumentException("unsupported integer operator");
                    };
                    if (!narrow) return result;
                    return ansi ? Math.toIntExact(result) : (int) result;
                }
                return switch (operator) {
                    case ADD -> a.doubleValue() + b.doubleValue();
                    case SUBTRACT -> a.doubleValue() - b.doubleValue();
                    case MULTIPLY -> a.doubleValue() * b.doubleValue();
                    case DIVIDE -> a.doubleValue() / b.doubleValue();
                    default -> throw new IllegalArgumentException("unsupported numeric operator");
                };
            }
        };
    }
}
