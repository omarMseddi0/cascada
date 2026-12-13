package com.cascada.sql.infra.calcite;

import java.util.ArrayDeque;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.util.SqlShuttle;

/** Walk left-associated binary chains without reassociating arithmetic or reordering predicates. */
abstract class ExpressionShuttle extends SqlShuttle {
    @Override
    public SqlNode visit(SqlCall call) {
        if (!binary(call) || !binary(call.operand(0))) return super.visit(call);
        var chain = new ArrayDeque<SqlBasicCall>();
        SqlNode left = call;
        while (binary(left)) {
            var current = (SqlBasicCall) left;
            chain.push(current);
            left = current.operand(0);
        }
        left = left.accept(this);
        while (!chain.isEmpty()) {
            var parent = chain.pop();
            SqlNode right = parent.operand(1).accept(this);
            left = left == parent.operand(0) && right == parent.operand(1) ? parent
                    : parent.getOperator().createCall(parent.getParserPosition(), left, right);
        }
        return left;
    }

    static boolean binary(SqlNode node) {
        return node instanceof SqlBasicCall call && call.operandCount() == 2
                && (call.getKind() == SqlKind.AND || call.getKind() == SqlKind.OR
                || SqlTrees.ARITHMETIC.contains(call.getKind()));
    }
}
