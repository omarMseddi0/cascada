package com.cascada.sql.infra.calcite;

import com.cascada.cache.domain.models.cube.CubeColumns;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeKeyFilter;
import com.cascada.cache.domain.models.cube.CubeKeyFilterOperator;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubeOperation;
import com.cascada.cache.domain.models.cube.CubePredicateType;
import com.cascada.cache.domain.models.cube.CubeProjection;
import com.cascada.cache.domain.models.cube.CubeSort;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.ports.out.ExactCubeSqlPort;
import com.cascada.sql.infra.configs.models.TimeDimensionMap;
import com.cascada.sql.infra.exceptions.UnsupportedSqlException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.type.SqlTypeName;

/** Proves one aggregate over a registered relation, optionally directly below an outer SELECT. */
public final class ExactCubeSqlAdapter implements ExactCubeSqlPort {
    private static final Set<SqlKind> PREDICATES = EnumSet.of(SqlKind.AND, SqlKind.OR, SqlKind.NOT,
            SqlKind.EQUALS, SqlKind.NOT_EQUALS, SqlKind.GREATER_THAN, SqlKind.GREATER_THAN_OR_EQUAL,
            SqlKind.LESS_THAN, SqlKind.LESS_THAN_OR_EQUAL, SqlKind.IS_NULL, SqlKind.IS_NOT_NULL);
    private final Set<String> paths;
    private final String timeColumn;
    private final TimeDimensionMap timeDimensions;

    public ExactCubeSqlAdapter(Set<String> paths, String timeColumn) {
        this.paths = Set.copyOf(paths);
        this.timeColumn = timeColumn;
        this.timeDimensions = new TimeDimensionMap(Set.of(timeColumn));
    }

    @Override
    public Optional<ExactCubeQuery> recognize(String physicalSql) {
        if (physicalSql.contains("${")) {
            return Optional.empty();
        }
        try {
            return Optional.of(extract(physicalSql));
        } catch (IllegalArgumentException | ArithmeticException | UnsupportedSqlException ineligible) {
            return Optional.empty();
        }
    }

    @Override
    public Optional<String> ordinarySource(String physicalSql) {
        try {
            SqlNode root = CalciteSql.parseQuery(physicalSql);
            if (root instanceof SqlOrderBy order) {
                root = order.query;
            }
            if (!(root instanceof SqlSelect select)) {
                return Optional.empty();
            }
            SqlNode from = select.getFrom();
            if (from instanceof SqlCall alias && alias.getKind() == SqlKind.AS && alias.operandCount() != 2) {
                return Optional.empty();
            }
            if (!(SqlTrees.stripAlias(from) instanceof SqlIdentifier identifier)
                    || identifier.names.size() != 2 || !identifier.names.getFirst().equalsIgnoreCase("delta")
                    || !paths.contains(identifier.names.getLast())) {
                return Optional.empty();
            }
            return Optional.of(identifier.names.getLast());
        } catch (UnsupportedSqlException unsupported) {
            return Optional.empty();
        }
    }

    @Override
    public String withSupportCount(String bucketSql, String input) {
        var select = (SqlSelect) CalciteSql.parseQuery(bucketSql);
        var proof = (SqlSelect) CalciteSql.parseQuery("SELECT COUNT(`" + input.replace("`", "``")
                + "`) AS " + CubeColumns.SUPPORT_COUNT);
        select.getSelectList().add(proof.getSelectList().get(0));
        return CalciteSql.unparse(select);
    }

    @Override
    public String stateStatement(ExactCubeQuery query, List<CubeInterval> ranges, Set<CubeMeasure> measures) {
        return ExactCubeSql.state(query, ranges, measures);
    }

    private ExactCubeQuery extract(String physicalSql) {
        SqlNode root = CalciteSql.parseQuery(physicalSql);
        SqlNode body = root instanceof SqlOrderBy order ? order.query : root;
        String outerToken = SqlTrees.unusedSentinel(physicalSql, "CASCADA_COMPLETE_AGGREGATE");

        var relations = new ExactCubeRelations(root);
        // Try the top-level aggregate first so ordinary hits need no graph traversal.
        if (body instanceof SqlSelect select) {
            var topLevelAggregate = candidate(root, relations, select, true, outerToken);
            if (topLevelAggregate != null) {
                return topLevelAggregate;
            }
        }
        var candidates = relations.aggregates();
        if (body instanceof SqlWith with) {
            SqlNode main = with.body instanceof SqlOrderBy order ? order.query : with.body;
            if (main instanceof SqlSelect select) {
                SqlNode ordered = root instanceof SqlOrderBy ? root : with.body;
                var result = candidate(ordered, relations, select, true, outerToken);
                if (result != null) return result;
            }
        }
        for (SqlSelect select : candidates) {
            var nestedAggregate = candidate(root, relations, select, select == body, outerToken);
            if (nestedAggregate != null) {
                return nestedAggregate;
            }
        }
        throw new IllegalArgumentException("no independent aggregate relation");
    }

    private ExactCubeQuery candidate(SqlNode root, ExactCubeRelations relations, SqlSelect inner, boolean topLevel,
                                     String outerToken) {
        try {
            return aggregate(root, relations, inner, topLevel, outerToken);
        } catch (IllegalArgumentException | ArithmeticException | UnsupportedSqlException ineligible) {
            return null;
        }
    }

    private ExactCubeQuery aggregate(SqlNode root, ExactCubeRelations relations, SqlSelect inner, boolean topLevel,
                                     String outerToken) {
        require(coreSelect(inner) && !inner.isDistinct() && inner.getHaving() == null);
        var chain = relations.sourceChain(inner, topLevel);
        var table = (SqlIdentifier) SqlTrees.stripAlias(chain.getFirst().getFrom());
        String path = table.names.getLast();
        require(paths.contains(path));
        var conjuncts = new ArrayList<SqlNode>();
        var referencedColumns = new HashSet<String>();
        Map<String, String> bindings = Map.of();
        for (var scope : chain) {
            String scopeName = qualifier(scope);
            bindFilters(scope, scopeName, bindings, conjuncts);
            if (scope != inner) bindings = project(scope, scopeName, bindings, referencedColumns);
        }
        String qualifier = qualifier(inner);
        var predicates = new TreeSet<String>();
        var keyFilters = new HashSet<CubeKeyFilter>();
        boolean allKeyFilters = true;
        var predicateTypes = new HashMap<String, CubePredicateType>();
        Long lower = null;
        Long upper = null;
        for (SqlNode node : conjuncts) {
            var bound = TimeBoundClassifier.classify(node, timeDimensions);
            if (bound != null) {
                require(((SqlCall) node).getOperandList().stream()
                        .filter(SqlIdentifier.class::isInstance)
                        .map(SqlIdentifier.class::cast)
                        .allMatch(identifier -> timeColumn.equals(identifier.getSimple())));
                if (bound.start() != null) {
                    lower = lower == null ? bound.start() : Math.max(lower, bound.start());
                }
                if (bound.end() != null) {
                    long end = Math.incrementExact(bound.end());
                    upper = upper == null ? end : Math.min(upper, end);
                }
                continue;
            }
            predicateTypes(node, predicateTypes);
            predicates.add(CalciteSql.unparse(node));
            var keyFilter = keyFilter(node);
            if (keyFilter == null) allKeyFilters = false;
            else keyFilters.add(keyFilter);
        }
        require(lower != null && upper != null);
        // Even a projected column unused by the aggregate must exist on the source.
        for (String column : referencedColumns) predicateTypes.putIfAbsent(column, CubePredicateType.ANY);
        var groupAliases = new HashSet<String>();
        var grain = groupingColumns(inner, qualifier, bindings, groupAliases);
        var projections = new ArrayList<CubeProjection>();
        var labels = new HashSet<String>();
        var measures = EnumSet.noneOf(CubeMeasure.class);
        String input = null;
        for (SqlNode item : inner.getSelectList()) {
            var projection = projection(item, qualifier, bindings);
            var operation = projection.operation();
            if (operation == CubeOperation.KEY) {
                require(grain.contains(projection.column()));
            } else {
                require(input == null || input.equals(projection.column()));
                input = projection.column();
                if (operation != CubeOperation.COUNT) {
                    measures.add(CubeMeasure.SUM);
                }
                if (operation != CubeOperation.SUM) {
                    measures.add(CubeMeasure.COUNT);
                }
            }
            String label = projection.label();
            require(label.matches("[A-Za-z_][A-Za-z_0-9]*") && labels.add(label.toLowerCase(Locale.ROOT)));
            projections.add(projection);
        }
        require(input != null && !input.equals(timeColumn));
        SqlNodeList sort = inner.getOrderList();
        SqlNode fetch = inner.getFetch();
        require(inner.getOffset() == null);
        if (topLevel && root instanceof SqlOrderBy ordered) {
            require(ordered.offset == null);
            fetch = ordered.fetch;
            sort = ordered.orderList;
        }
        List<CubeSort> order = sorts(sort, projections);
        Integer limit = fetch == null ? null : Math.toIntExact(number(fetch));
        require(limit == null || limit >= 0 && !order.isEmpty());
        require(topLevel || (order.isEmpty() && limit == null));

        String outerSql = topLevel ? null : relations.statement(path, inner, outerToken);
        return ExactCubeQuery.builder()
                .path(path)
                .timeColumn(timeColumn)
                .interval(new CubeInterval(lower, upper))
                .predicate(predicates.stream().map(predicate -> "(" + predicate + ")")
                        .collect(Collectors.joining(" AND ")))
                .predicateTypes(predicateTypes)
                .keyFilters(allKeyFilters ? List.copyOf(keyFilters) : List.of())
                .grain(grain)
                .groupAliases(groupAliases)
                .input(input)
                .measures(measures)
                .projections(projections)
                .order(order)
                .limit(limit)
                .outerSql(outerSql)
                .outerRelation(outerToken)
                .build();
    }

    private List<String> groupingColumns(SqlSelect select, String qualifier, Map<String, String> bindings,
                                         Set<String> usedAliases) {
        var renamedColumns = new HashMap<String, String>();
        for (SqlNode item : select.getSelectList()) {
            if (item.getKind() == SqlKind.AS && SqlTrees.stripAlias(item) instanceof SqlIdentifier identifier) {
                String alias = SqlTrees.outputName(item);
                String original = column(identifier, qualifier);
                if (!alias.equals(original)) {
                    renamedColumns.put(alias, original);
                }
            }
        }
        var grain = new ArrayList<String>();
        if (select.getGroup() == null) {
            return grain;
        }
        for (SqlNode key : select.getGroup()) {
            String name = column(key, qualifier);
            var identifier = (SqlIdentifier) key;
            if (identifier.isSimple() && renamedColumns.containsKey(name)) {
                require(bindings.keySet().stream().noneMatch(identifier.getSimple()::equalsIgnoreCase));
                usedAliases.add(name);
                name = renamedColumns.get(name);
            }
            name = resolve(bindings, name);
            require(!name.equals(timeColumn) && !grain.contains(name));
            grain.add(name);
        }
        return grain;
    }

    private static CubeProjection projection(SqlNode item, String qualifier, Map<String, String> bindings) {
        SqlNode expression = SqlTrees.stripAlias(item);
        String label = SqlTrees.outputName(item);
        if (expression instanceof SqlIdentifier) {
            return new CubeProjection(CubeOperation.KEY, resolve(bindings, column(expression, qualifier)), label);
        }

        require(expression instanceof SqlCall && item != expression);
        var aggregate = (SqlCall) expression;
        require(aggregate.getFunctionQuantifier() == null && aggregate.operandCount() == 1);
        var operation = CubeOperation.valueOf(aggregate.getOperator().getName().toUpperCase(Locale.ROOT));
        require(operation != CubeOperation.KEY);
        return new CubeProjection(operation, resolve(bindings, column(aggregate.operand(0), qualifier)), label);
    }

    private static boolean coreSelect(SqlSelect select) {
        return !select.hasHints() && !select.isKeywordPresent(SqlSelectKeyword.STREAM)
                && select.getQualify() == null && select.getWindowList().isEmpty();
    }

    private static String qualifier(SqlSelect select) {
        SqlNode from = select.getFrom();
        if (from instanceof SqlCall alias && alias.getKind() == SqlKind.AS) return simple(alias.operand(1));
        return from instanceof SqlIdentifier table && table.isSimple() ? table.getSimple() : null;
    }

    // An empty map denotes an unrestricted source (*). Explicit projections hide omitted names.
    private static String resolve(Map<String, String> bindings, String name) {
        if (bindings.isEmpty()) return name;
        require(bindings.containsKey(name));
        return bindings.get(name);
    }

    private static Map<String, String> project(SqlSelect select, String qualifier,
                                               Map<String, String> inputs, Set<String> referenced) {
        var items = select.getSelectList();
        if (items.size() == 1 && items.get(0) instanceof SqlIdentifier star && star.isStar()) {
            require(star.names.size() == 1 || star.names.size() == 2 && star.names.getFirst().equals(qualifier));
            return inputs;
        }
        var outputs = new HashMap<String, String>();
        var labels = new HashSet<String>();
        for (var item : items) {
            String name = resolve(inputs, column(SqlTrees.stripAlias(item), qualifier));
            String label = SqlTrees.outputName(item);
            require(labels.add(label.toLowerCase(Locale.ROOT)));
            outputs.put(label, name);
            referenced.add(name);
        }
        require(!outputs.isEmpty());
        return outputs;
    }

    private static void bindFilters(SqlSelect select, String qualifier, Map<String, String> inputs,
                                    List<SqlNode> conjuncts) {
        if (select.getWhere() == null) return;
        var binder = new ExpressionShuttle() {
            @Override public SqlNode visit(SqlIdentifier identifier) {
                String physical = resolve(inputs, column(identifier, qualifier));
                return new SqlIdentifier(physical, identifier.getParserPosition());
            }
        };
        for (SqlNode term : SqlTrees.conjuncts(select.getWhere())) {
            require(predicate(term));
            conjuncts.add(term.accept(binder));
        }
    }

    private static void predicateTypes(SqlNode node, Map<String, CubePredicateType> types) {
        if (node instanceof SqlIdentifier identifier) {
            requireType(types, identifier, CubePredicateType.BOOLEAN);
            return;
        }
        if (node instanceof SqlLiteral literal) {
            require(literal.getTypeName() == SqlTypeName.BOOLEAN || literal.getTypeName() == SqlTypeName.NULL);
            return;
        }
        var call = (SqlCall) node;
        switch (call.getKind()) {
            case AND, OR, NOT -> {
                for (SqlNode child : call.getOperandList()) predicateTypes(child, types);
            }
            case IS_NULL, IS_NOT_NULL -> {
                require(call.operand(0) instanceof SqlIdentifier);
                requireType(types, call.operand(0), CubePredicateType.ANY);
            }
            default -> {
                SqlNode first = call.operand(0);
                SqlNode second = call.operand(1);
                if (second instanceof SqlIdentifier) {
                    SqlNode temporary = first;
                    first = second;
                    second = temporary;
                }
                require(first instanceof SqlIdentifier && second instanceof SqlLiteral);
                var literal = (SqlLiteral) second;
                CubePredicateType required = switch (literal.getTypeName()) {
                    case NULL -> CubePredicateType.ANY;
                    case CHAR -> CubePredicateType.STRING;
                    case BOOLEAN -> CubePredicateType.BOOLEAN;
                    case DECIMAL -> {
                        number(second); // integer literal representable without narrowing or rounding
                        yield CubePredicateType.INTEGRAL;
                    }
                    default -> throw new IllegalArgumentException("unsupported typed predicate literal");
                };
                requireType(types, (SqlIdentifier) first, required);
            }
        }
    }

    private static void requireType(Map<String, CubePredicateType> types, SqlIdentifier identifier, CubePredicateType required) {
        types.merge(identifier.getSimple(), required, (previous, next) -> {
            if (previous == CubePredicateType.ANY) {
                return next;
            }
            require(next == CubePredicateType.ANY || previous == next);
            return previous;
        });
    }

    private static CubeKeyFilter keyFilter(SqlNode node) {
        if (!(node instanceof SqlCall call)) {
            return null;
        }
        SqlNode left = call.operand(0);
        if (call.getKind() == SqlKind.IS_NULL || call.getKind() == SqlKind.IS_NOT_NULL) {
            if (!(left instanceof SqlIdentifier column)) {
                return null;
            }
            var operator = call.getKind() == SqlKind.IS_NULL ? CubeKeyFilterOperator.IS_NULL : CubeKeyFilterOperator.IS_NOT_NULL;
            return new CubeKeyFilter(column.getSimple(), operator, null);
        }
        if (call.operandCount() != 2) {
            return null;
        }
        SqlNode right = call.operand(1);
        boolean reversed = right instanceof SqlIdentifier;
        if (!((reversed ? right : left) instanceof SqlIdentifier column)) {
            return null;
        }
        SqlNode value = reversed ? left : right;
        if (call.getKind() == SqlKind.EQUALS && value instanceof SqlCharStringLiteral literal
                && literal.getNlsString().getCharsetName() == null
                && literal.getNlsString().getCollation() == null
                && literal.getNlsString().getValue().matches("[A-Za-z0-9 _.:-]*")) {
            return new CubeKeyFilter(column.getSimple(), CubeKeyFilterOperator.STRING_EQUALS,
                    literal.getNlsString().getValue());
        }
        if (!(value instanceof SqlNumericLiteral literal) || !literal.isInteger()) {
            return null;
        }
        var operator = switch (call.getKind()) {
            case EQUALS -> CubeKeyFilterOperator.INTEGER_EQUALS;
            case NOT_EQUALS -> CubeKeyFilterOperator.INTEGER_NOT_EQUALS;
            case LESS_THAN -> reversed ? CubeKeyFilterOperator.INTEGER_GREATER : CubeKeyFilterOperator.INTEGER_LESS;
            case LESS_THAN_OR_EQUAL -> reversed ? CubeKeyFilterOperator.INTEGER_GREATER_OR_EQUAL
                    : CubeKeyFilterOperator.INTEGER_LESS_OR_EQUAL;
            case GREATER_THAN -> reversed ? CubeKeyFilterOperator.INTEGER_LESS : CubeKeyFilterOperator.INTEGER_GREATER;
            case GREATER_THAN_OR_EQUAL -> reversed ? CubeKeyFilterOperator.INTEGER_LESS_OR_EQUAL
                    : CubeKeyFilterOperator.INTEGER_GREATER_OR_EQUAL;
            default -> null;
        };
        return operator == null ? null
                : new CubeKeyFilter(column.getSimple(), operator, Long.toString(number(value)));
    }

    private static boolean predicate(SqlNode node) {
        return node != null && !SqlTrees.anyNode(node, term -> {
            if (term instanceof SqlIdentifier identifier) return identifier.isStar();
            if (term instanceof SqlLiteral) return false;
            return !(term instanceof SqlCall call) || !PREDICATES.contains(call.getKind());
        });
    }

    private static List<CubeSort> sorts(SqlNodeList nodes, List<CubeProjection> projections) {
        var result = new ArrayList<CubeSort>();
        if (nodes == null) {
            return result;
        }
        for (SqlNode node : nodes) {
            Boolean nullsFirst = null;
            if (node.getKind() == SqlKind.NULLS_FIRST || node.getKind() == SqlKind.NULLS_LAST) {
                nullsFirst = node.getKind() == SqlKind.NULLS_FIRST;
                node = ((SqlCall) node).operand(0);
            }
            boolean descending = node.getKind() == SqlKind.DESCENDING;
            if (descending) {
                node = ((SqlCall) node).operand(0);
            }
            String label = simple(node);
            require(projections.stream().anyMatch(p -> p.label().equals(label)));
            result.add(CubeSort.builder()
                    .label(label)
                    .descending(descending)
                    .nullsFirst(nullsFirst == null ? !descending : nullsFirst)
                    .build());
        }
        return result;
    }

    private static String column(SqlNode node, String qualifier) {
        require(node instanceof SqlIdentifier);
        var identifier = (SqlIdentifier) node;
        if (identifier.isSimple()) {
            return simple(identifier);
        }
        require(identifier.names.size() == 2 && qualifier != null && qualifier.equals(identifier.names.getFirst()));
        return simple(new SqlIdentifier(identifier.names.getLast(), identifier.getParserPosition()));
    }

    private static String simple(SqlNode node) {
        require(node instanceof SqlIdentifier && ((SqlIdentifier) node).isSimple());
        String name = ((SqlIdentifier) node).getSimple();
        require(name.matches("[A-Za-z_][A-Za-z_0-9]*") && !name.equalsIgnoreCase("ALL"));
        return name;
    }

    private static long number(SqlNode node) {
        require(node instanceof SqlNumericLiteral && ((SqlNumericLiteral) node).isInteger());
        return ((SqlNumericLiteral) node).bigDecimalValue().longValueExact();
    }

    private static void require(boolean condition) {
        if (!condition) {
            throw new IllegalArgumentException("unsupported exact aggregate SQL");
        }
    }
}
