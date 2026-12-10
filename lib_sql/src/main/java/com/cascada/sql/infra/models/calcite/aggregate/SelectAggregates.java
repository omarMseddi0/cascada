package com.cascada.sql.infra.models.calcite.aggregate;

import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.models.query.CompositeFormula;
import java.util.List;
import java.util.Map;
import org.apache.calcite.sql.SqlBasicCall;
import lombok.Builder;

/** Aggregate calls, merge operations and formulas discovered while walking a SELECT list. */
@Builder
public record SelectAggregates(List<SqlBasicCall> calls,
                               List<String> specifications,
                               Map<String, String> compositeAliases,
                               Map<String, AggregateFunction> combineFunctions,
                               Map<String, CompositeFormula> formulas) {
}
