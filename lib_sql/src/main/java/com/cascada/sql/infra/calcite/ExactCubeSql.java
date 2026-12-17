package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

final class ExactCubeSql {
    private ExactCubeSql() {}

    static String state(ExactCubeQuery query, List<CubeInterval> ranges, Set<CubeMeasure> measures) {
        var selectItems = new ArrayList<String>();
        var grain = query.grain().stream().map(ExactCubeSql::quote).toList();
        for (int keyIndex = 0; keyIndex < grain.size(); keyIndex++) {
            selectItems.add(grain.get(keyIndex) + " AS cube_k" + keyIndex);
        }
        String aggregateInput = quote(query.input());
        selectItems.add("COUNT(" + aggregateInput + ") AS cube_rows");
        for (var measure : measures.stream().sorted().toList()) {
            selectItems.add(measure.name() + "(" + aggregateInput + ") AS " + measure.stateLabel());
        }
        if (ranges.isEmpty()) throw new IllegalArgumentException("missing physical range");
        var bounds = new StringBuilder();
        appendRanges(bounds, quote(query.timeColumn()), ranges, 0, ranges.size());
        return "SELECT " + String.join(", ", selectItems) + " FROM delta." + quote(query.path())
                + " WHERE " + bounds
                + (query.predicate().isEmpty() ? "" : " AND " + query.predicate())
                + (grain.isEmpty() ? "" : " GROUP BY " + String.join(", ", grain));
    }

    // Keep the predicate tree balanced even for highly fragmented time windows.
    private static void appendRanges(StringBuilder out, String column, List<CubeInterval> ranges, int from, int to) {
        if (to - from == 1) {
            var range = ranges.get(from);
            out.append(column).append(" >= ").append(range.start())
                    .append(" AND ").append(column).append(" < ").append(range.end());
            return;
        }
        int middle = from + (to - from) / 2;
        out.append("((");
        appendRanges(out, column, ranges, from, middle);
        out.append(") OR (");
        appendRanges(out, column, ranges, middle, to);
        out.append("))");
    }

    private static String quote(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }
}
