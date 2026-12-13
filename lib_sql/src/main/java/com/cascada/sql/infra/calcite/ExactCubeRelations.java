package com.cascada.sql.infra.calcite;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.SqlWithItem;

/** Finds independent aggregate relations while leaving resolution of the surrounding SQL to Spark. */
final class ExactCubeRelations {
    private final SqlNode root;
    private final Map<SqlSelect, Map<String, SqlWithItem>> scopes = new IdentityHashMap<>();
    private final Map<SqlWithItem, Map<String, SqlWithItem>> definitionScopes = new IdentityHashMap<>();

    ExactCubeRelations(SqlNode root) {
        this.root = root;
    }

    List<SqlSelect> aggregates() {
        var candidates = new ArrayList<SqlSelect>();
        Set<SqlNode> ordered = Collections.newSetFromMap(new IdentityHashMap<>());
        root.accept(new ExpressionShuttle() {
            private final Set<SqlNode> visited = Collections.newSetFromMap(new IdentityHashMap<>());
            private Map<String, SqlWithItem> scope = Map.of();

            @Override public SqlNode visit(SqlCall call) {
                if (call instanceof SqlWith with) {
                    var previous = scope;
                    var local = new HashMap<>(scope);
                    for (SqlNode node : with.withList) {
                        var item = (SqlWithItem) node;
                        require(!item.recursive.booleanValue());
                        definitionScopes.put(item, Map.copyOf(local));
                        // Shadowing can resolve differently under Spark's CTE precedence modes.
                        // Leave that binding to Spark when two scopes can name the same relation.
                        require(local.put(key(item.name.getSimple()), item) == null);
                    }
                    scope = local;
                    with.body.accept(this);
                    scope = previous;
                    return call;
                }
                if (call instanceof SqlOrderBy order) {
                    ordered.add(order.query);
                }
                if (call instanceof SqlSelect select) {
                    if (!visited.add(select)) {
                        return call;
                    }
                    scopes.put(select, scope);
                    if (!ordered.contains(select) && select.getSelectList().stream().anyMatch(SqlTrees::containsAggregate)) {
                        candidates.add(select);
                    }
                    followReferences(select.getFrom());
                }
                return super.visit(call);
            }

            private void followReferences(SqlNode node) {
                if (node instanceof SqlJoin join) {
                    followReferences(join.getLeft());
                    followReferences(join.getRight());
                } else if (SqlTrees.stripAlias(node) instanceof SqlIdentifier id && id.isSimple()) {
                    SqlWithItem cte = scope.get(key(id.getSimple()));
                    if (cte != null) {
                        require(cte.name.getSimple().equals(id.getSimple()));
                        var previous = scope;
                        scope = definitionScopes.get(cte);
                        cte.query.accept(this);
                        scope = previous;
                    }
                }
            }
        });
        return candidates;
    }

    /** Resolve only single-source, row-preserving SELECTs. Visit the physical source first. */
    List<SqlSelect> sourceChain(SqlSelect aggregate, boolean topLevel) {
        var chain = new ArrayList<SqlSelect>();
        var referenced = Collections.newSetFromMap(new IdentityHashMap<SqlWithItem, Boolean>());
        SqlSelect select = aggregate;
        while (true) {
            chain.add(select);
            SqlNode from = select.getFrom();
            SqlNode input = SqlTrees.stripAlias(from);
            if (from != input) require(((SqlCall) from).operandCount() == 2);
            if (input instanceof SqlIdentifier table) {
                if (table.names.size() == 2 && table.names.getFirst().equalsIgnoreCase("delta")) break;
                require(table.isSimple());
                var cte = scopes.getOrDefault(select, Map.of()).get(key(table.getSimple()));
                require(cte != null && cte.name.getSimple().equals(table.getSimple()));
                require(cte.columnList == null && referenced.add(cte));
                input = cte.query;
            }
            require(input instanceof SqlSelect && transparent((SqlSelect) input));
            select = (SqlSelect) input;
        }
        // Replacing the entire statement must not hide errors in unrelated definitions.
        SqlNode body = root instanceof SqlOrderBy order ? order.query : root;
        if (topLevel && body instanceof SqlWith with) require(referenced.size() == with.withList.size());
        return chain.reversed();
    }

    private static boolean transparent(SqlSelect select) {
        return !select.hasHints() && !select.isDistinct() && !select.isKeywordPresent(SqlSelectKeyword.STREAM)
                && select.getGroup() == null && select.getHaving() == null && select.getQualify() == null
                && select.getWindowList().isEmpty() && (select.getOrderList() == null || select.getOrderList().isEmpty())
                && select.getFetch() == null && select.getOffset() == null;
    }

    String statement(String path, SqlSelect replacement, String relation) {
        SqlNode substitute = CalciteSql.parseQuery("SELECT * FROM " + relation);
        var rewriter = new ExpressionShuttle() {
            private final Set<String> ctes = new java.util.HashSet<>();

            @Override public SqlNode visit(SqlCall call) {
                if (call == replacement) {
                    return substitute;
                }
                if (call instanceof SqlWith with) {
                    var previous = Set.copyOf(ctes);
                    var items = new org.apache.calcite.sql.SqlNodeList(with.withList.getParserPosition());
                    for (SqlNode node : with.withList) {
                        var item = (SqlWithItem) node;
                        require(!item.recursive.booleanValue());
                        SqlNode bound = item.accept(this);
                        items.add(bound);
                        ctes.add(item.name.getSimple());
                    }
                    SqlNode body = with.body.accept(this);
                    ctes.retainAll(previous);
                    return new SqlWith(with.getParserPosition(), items, body);
                }
                if (call instanceof SqlSelect select) {
                    SqlSelect visited = (SqlSelect) super.visit(call);
                    SqlNode from = bind(visited.getFrom());
                    if (from == visited.getFrom()) {
                        return visited;
                    }
                    SqlSelect copy = (SqlSelect) visited.clone(visited.getParserPosition());
                    copy.setFrom(from);
                    return copy;
                }
                return super.visit(call);
            }

            private SqlNode bind(SqlNode node) {
                if (node == null || node instanceof SqlSelect || node instanceof SqlOrderBy
                        || node instanceof SqlWith || SqlTrees.isSetOperation(node) || node.getKind() == SqlKind.VALUES) {
                    return node;
                }
                if (node instanceof SqlIdentifier table) {
                    if (table.isSimple()) {
                        require(ctes.contains(table.getSimple()));
                        return table;
                    }
                    require(table.names.size() == 2 && table.names.getFirst().equalsIgnoreCase("delta")
                            && table.names.getLast().equals(path));
                    return table;
                }
                if (node instanceof SqlJoin join) {
                    var copy = (SqlJoin) join.clone(join.getParserPosition());
                    copy.setLeft(bind(join.getLeft()));
                    copy.setRight(bind(join.getRight()));
                    return copy;
                }
                if (node instanceof SqlCall alias && alias.getKind() == SqlKind.AS) {
                    SqlNode[] operands = alias.getOperandList().toArray(SqlNode[]::new);
                    operands[0] = bind(operands[0]);
                    return alias.getOperator().createCall(alias.getParserPosition(), operands);
                }
                throw new IllegalArgumentException("unbound relation in exact cube query");
            }
        };
        return CalciteSql.unparse(root.accept(rewriter));
    }

    private static void require(boolean condition) {
        if (!condition) {
            throw new IllegalArgumentException("unbound query graph");
        }
    }

    private static String key(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
