package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.models.query.CompositeFormula;
import com.cascada.sql.infra.models.calcite.aggregate.SelectAggregates;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;

/** Reads aggregate definitions and the formulas that run after the buckets have been merged. */
final class SelectAggregateExtractor {

    private static boolean isNumericConstant(SqlNode expression) {
        if (expression instanceof SqlCall call) {
            return SqlTrees.ARITHMETIC.contains(call.getKind())
                    && call.getOperandList().stream().allMatch(SelectAggregateExtractor::isNumericConstant);
        }
        return expression instanceof org.apache.calcite.sql.SqlNumericLiteral;
    }

    SelectAggregates extract(SqlSelect select) {
        List<SqlBasicCall> calls = new ArrayList<>();
        List<String> specifications = new ArrayList<>();
        Map<String, String> compositeAliases = new LinkedHashMap<>();
        Map<String, AggregateFunction> combineFunctions = new LinkedHashMap<>();
        Map<String, CompositeFormula> formulas = new LinkedHashMap<>();

        for (SqlNode item : select.getSelectList()) {
            SqlNode expression = SqlTrees.stripAlias(item);
            List<SqlBasicCall> ingredients = new ArrayList<>();
            collectAggregateCalls(expression, ingredients);
            if (ingredients.isEmpty()) {
                // Every bucket carries the same Spark-evaluated constant. Combining it
                // idempotently also preserves nulls and the original numeric type.
                if (expression != item && isNumericConstant(expression)) {
                    combineFunctions.put(SqlTrees.outputName(item), AggregateFunction.MAXIMUM);
                }
                continue;
            }
            calls.addAll(ingredients);

            String alias = expression == item ? null : SqlTrees.outputName(item);
            String rendered = CalciteSql.unparse(expression);
            boolean singleAggregate = ingredients.size() == 1 && SqlTrees.isAggregateCall(expression);
            if (singleAggregate) {
                String outputColumn = alias == null ? rendered : alias;
                // Use the parsed operator so aliases such as MAX(latency) AS peak keep their merge rule.
                AggregateFunction.fromSqlName(ingredients.getFirst().getOperator().getName())
                        .ifPresent(function -> combineFunctions.put(outputColumn, function));
            } else if (alias != null) {
                SqlNode formula = replaceAggregatesWithIngredientNames(select, expression);
                compositeAliases.put(alias, CalciteSql.unparse(formula));
                formulas.put(alias, CompositeFormulaCompiler.compile(formula));
                for (SqlBasicCall ingredient : ingredients) {
                    String ingredientSql = CalciteSql.unparse(ingredient);
                    String name = CompositeIngredientNames.alias(select, ingredient);
                    combineFunctions.put(name, AggregateFunction.fromSqlName(ingredient.getOperator().getName()).orElse(null));
                    specifications.add(ingredientSql + " AS " + name);
                }
            }
            specifications.add(alias == null ? rendered : rendered + " AS " + alias);
        }
        return SelectAggregates.builder()
                .calls(calls)
                .specifications(specifications)
                .compositeAliases(compositeAliases)
                .combineFunctions(combineFunctions)
                .formulas(formulas)
                .build();
    }

    private void collectAggregateCalls(SqlNode expression, List<SqlBasicCall> calls) {
        if (!(expression instanceof SqlCall call)) {
            return;
        }
        if (call instanceof SqlBasicCall aggregate && SqlTrees.isAggregateCall(aggregate)) {
            calls.add(aggregate);
            return;
        }
        for (SqlNode operand : call.getOperandList()) {
            collectAggregateCalls(operand, calls);
        }
    }

    private SqlNode replaceAggregatesWithIngredientNames(SqlSelect select, SqlNode expression) {
        return expression.accept(new ExpressionShuttle() {
            @Override
            public SqlNode visit(SqlCall call) {
                if (call instanceof SqlBasicCall aggregate && SqlTrees.isAggregateCall(aggregate)) {
                    String name = CompositeIngredientNames.alias(select, aggregate);
                    return new SqlIdentifier(name, call.getParserPosition());
                }
                return super.visit(call);
            }
        });
    }
}
