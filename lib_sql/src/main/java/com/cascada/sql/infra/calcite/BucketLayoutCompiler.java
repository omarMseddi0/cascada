package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.models.hashing.HashComponents;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import com.cascada.cache.domain.models.query.BucketLayout;
import com.cascada.sql.infra.configs.models.TimeDimensionMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;

/** Builds storage identity separately from the physical SQL and the requested output schema. */
final class BucketLayoutCompiler {
    private BucketLayoutCompiler() {}

    static BucketLayout compile(SqlSelect original, List<String> groups, HashComponents components,
                                TimeDimensionMap dimensions, int storageStepSeconds) {
        SqlSelect select = (SqlSelect) stripSingleSourceQualifier(original, original);
        var identity = HashComponents.of(groups, components.aggregates(), components.filters());
        if (select != original) {
            var normalizedGroups = select.getGroup() == null ? List.<String>of() : select.getGroup().stream()
                    .map(key -> CalciteSql.unparse(TimeStepNormalizer.bucketOutput(key, dimensions, storageStepSeconds)))
                    .toList();
            var aggregates = new SelectAggregateExtractor().extract(select);
            var normalized = new AggregateNormalizer().normalize(aggregates.calls());
            var window = new CanonicalTimeSeriesAnalyzer().extractTimeRangeAndFilters(select, dimensions);
            identity = HashComponents.of(normalizedGroups, normalized.normalizedForHash(), window.filters());
        }
        var labels = new HashMap<String, String>();
        var stored = new HashSet<String>();
        var averages = new HashSet<String>();
        var projections = new ArrayList<String>();
        var outputs = new HashSet<String>();
        int measureIndex = 0;
        for (SqlNode item : select.getSelectList()) {
            String label = SqlTrees.outputName(item);
            if (!outputs.add(label)) return BucketLayout.ORIGINAL;
            SqlNode expression = SqlTrees.stripAlias(item);
            if (expression instanceof SqlIdentifier identifier) {
                String key = SqlTrees.lastName(identifier);
                if (AverageIngredients.isReservedName(key) || !stored.add(key)) return BucketLayout.ORIGINAL;
                labels.put(label, key);
                projections.add(CalciteSql.unparse(identifier));
            } else if (expression == item || TimeBuckets.match(expression, dimensions).isPresent()) {
                // Bare aggregate labels are assigned by Spark. Time outputs carry the bucket key.
                projections.add(CalciteSql.unparse(TimeStepNormalizer.bucketOutput(item, dimensions, storageStepSeconds)));
            } else {
                String slot = AverageIngredients.RESERVED_PREFIX + "slot_" + measureIndex++;
                projections.add(CalciteSql.unparse(expression) + " AS " + slot);
                if (expression instanceof SqlBasicCall call && GapQueryBuilder.isAverageCall(call)) {
                    averages.add(label);
                }
                // Composite ingredients already use expression-based private names.
                if (SqlTrees.isAggregateCall(expression) || !SqlTrees.containsAggregate(expression)) {
                    labels.put(label, slot);
                }
            }
        }
        return new BucketLayout(identity, projections, labels, averages);
    }

    static SqlNode stripSingleSourceQualifier(SqlSelect select, SqlNode expression) {
        if (!(select.getFrom() instanceof SqlCall source) || source.getKind() != SqlKind.AS
                || source.operandCount() != 2 || !(source.operand(0) instanceof SqlIdentifier)
                || !(source.operand(1) instanceof SqlIdentifier alias) || !alias.isSimple()) {
            return expression;
        }
        return expression.accept(new ExpressionShuttle() {
            @Override public SqlNode visit(SqlCall call) {
                return call == source ? call : super.visit(call);
            }

            @Override public SqlNode visit(SqlIdentifier id) {
                if (id.names.size() == 2 && !id.isStar() && id.names.getFirst().equals(alias.getSimple())) {
                    return id.getComponent(1);
                }
                return id;
            }
        });
    }
}
