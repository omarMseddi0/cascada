package com.cascada.sql.infra.calcite;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;

/** Converts SQL structure into stable identity components for the cache key. */
final class CanonicalSqlSignatures {
    private CanonicalSqlSignatures() {
    }

    // HAVING, join predicates and DISTINCT remain part of the identity even if a query cannot be merged.
    static List<String> logic(SqlSelect select) {
        List<String> logicSignature = new ArrayList<>();
        if (select.isDistinct()) {
            logicSignature.add("DISTINCT");
        }
        if (select.getHaving() != null) {
            logicSignature.add("HAVING " + CalciteSql.unparse(select.getHaving()));
        }
        if (select.getFrom() != null) {
            collectJoinConditions(select.getFrom(), logicSignature);
        }
        return new ArrayList<>(new TreeSet<>(logicSignature));
    }

    private static void collectJoinConditions(SqlNode from, List<String> logicSignatureOut) {
        if (from.getKind() != SqlKind.JOIN) {
            return;
        }
        SqlJoin join = (SqlJoin) from;
        collectJoinConditions(join.getLeft(), logicSignatureOut);
        collectJoinConditions(join.getRight(), logicSignatureOut);
        if (join.getCondition() != null) {
            logicSignatureOut.add("JOIN ON " + CalciteSql.unparse(join.getCondition()));
        }
    }

    static List<String> projection(SqlSelect select) {
        List<String> projections = new ArrayList<>();
        for (SqlNode item : select.getSelectList()) {
            projections.add(item instanceof SqlBasicCall call && item.getKind() == SqlKind.AS
                    ? CalciteSql.unparse(call.operand(0)) + " AS " + CalciteSql.unparse(call.operand(1))
                    : CalciteSql.unparse(item));
        }
        return projections;
    }

    static List<String> sources(SqlSelect select) {
        Set<String> sources = new TreeSet<>();
        SqlNode from = select.getFrom();
        if (from != null) {
            collectSources(from, sources);
        }
        return new ArrayList<>(sources);
    }

    private static void collectSources(SqlNode from, Set<String> sources) {
        switch (from.getKind()) {
            case JOIN -> {
                SqlJoin join = (SqlJoin) from;
                collectSources(join.getLeft(), sources);
                collectSources(join.getRight(), sources);
            }
            case AS -> sources.add(CalciteSql.unparse(((SqlBasicCall) from).operand(0)));
            default -> sources.add(CalciteSql.unparse(from));
        }
    }
}
