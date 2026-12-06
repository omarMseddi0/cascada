package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import java.util.ArrayList;
import java.util.Set;

final class ExactCubeSql {
    private ExactCubeSql() {}

    static String state(ExactCubeQuery query, CubeInterval range, Set<CubeMeasure> measures) {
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
        String timeColumn = quote(query.timeColumn());
        return "SELECT " + String.join(", ", selectItems) + " FROM delta." + quote(query.path())
                + " WHERE " + timeColumn + " >= " + range.start() + " AND " + timeColumn + " < " + range.end()
                + (query.predicate().isEmpty() ? "" : " AND " + query.predicate())
                + (grain.isEmpty() ? "" : " GROUP BY " + String.join(", ", grain));
    }

    private static String quote(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }
}
