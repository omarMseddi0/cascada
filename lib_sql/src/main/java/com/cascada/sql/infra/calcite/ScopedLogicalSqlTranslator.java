package com.cascada.sql.infra.calcite;

import com.cascada.sql.infra.configs.models.RegisteredTable;
import com.cascada.sql.infra.configs.TableCatalog;
import com.cascada.sql.infra.exceptions.UnsupportedSqlException;
import java.util.*;
import org.apache.calcite.sql.*;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlShuttle;

/** Resolves each SELECT scope separately, preserving the logical output names of derived relations. */
final class ScopedLogicalSqlTranslator {
    private final TableCatalog catalog;
    private final LogicalToPhysicalSqlTranslator translator;
    private final Map<String, Set<String>> cteTimes = new HashMap<>();
    private final Map<SqlSelect, Set<String>> inputTimes = new IdentityHashMap<>();
    private final Map<SqlNode, Set<String>> projectedTimes = new IdentityHashMap<>();
    private final Map<String, RegisteredTable> wildcardRelations = new HashMap<>();
    private final Map<String, String> paths = new LinkedHashMap<>();
    private final Set<SqlNode> translated = Collections.newSetFromMap(new IdentityHashMap<>());
    private final String sentinelPrefix;

    ScopedLogicalSqlTranslator(TableCatalog catalog, String originalSql, LogicalToPhysicalSqlTranslator translator) {
        this.translator = translator;
        this.catalog = catalog;
        sentinelPrefix = SqlTrees.unusedSentinel(originalSql, "CASCADA_SCOPED_SOURCE");
    }

    String translate(SqlNode root) {
        String sql = CalciteSql.unparse(query(root, Set.of(), Map.of()));
        var tokens = java.util.regex.Pattern.compile(java.util.regex.Pattern.quote(sentinelPrefix) + "_[0-9]+");
        return tokens.matcher(sql).replaceAll(match -> java.util.regex.Matcher.quoteReplacement(
                paths.getOrDefault(match.group(), match.group())));
    }

    private SqlNode query(SqlNode root, Set<String> ctes, Map<String, RegisteredTable> parents) {
        if (translated.contains(root)) return root;
        if (root instanceof SqlOrderBy order) {
            // Keep ORDER BY in the same resolver scope as its SELECT.
            if (order.query instanceof SqlSelect select) {
                return select(select, order, ctes, parents);
            }
            return new SqlOrderBy(order.getParserPosition(), query(order.query, ctes, parents),
                    order.orderList, order.offset, order.fetch);
        }
        if (root instanceof SqlWith with) {
            Set<String> names = new HashSet<>(ctes);
            var previousTimes = new HashMap<>(cteTimes);
            Map<String, RegisteredTable> previousMappings = new HashMap<>(wildcardRelations);
            for (SqlNode node : with.withList) {
                SqlWithItem item = (SqlWithItem) node;
                RegisteredTable passthrough = item.columnList == null ? passthroughTable(item.query, names) : null;
                item.setOperand(2, query(item.query, names, parents));
                cteTimes.put(key(item.name.getSimple()), item.columnList == null
                        ? outputTimes(item.query) : renamedTimes(item.query, item.columnList.getList()));
                names.add(key(item.name.getSimple()));
                wildcardRelations.remove(key(item.name.getSimple()));
                if (passthrough != null) wildcardRelations.put(key(item.name.getSimple()), passthrough);
            }
            with.setOperand(1, query(with.body, names, parents));
            cteTimes.clear();
            cteTimes.putAll(previousTimes);
            wildcardRelations.clear();
            wildcardRelations.putAll(previousMappings);
            translated.add(with);
            return with;
        }
        if (root instanceof SqlSelect select) return select(select, null, ctes, parents);
        if (root instanceof SqlCall call && SqlTrees.isSetOperation(root)) {
            for (int index = 0; index < call.operandCount(); index++)
                call.setOperand(index, query(call.operand(index), ctes, parents));
            return call;
        }
        throw new UnsupportedSqlException("unsupported logical query root: " + root.getKind());
    }

    private SqlNode select(SqlSelect select, SqlOrderBy order, Set<String> ctes,
                           Map<String, RegisteredTable> parents) {
        Map<String, RegisteredTable> sources = new LinkedHashMap<>();
        if (select.getFrom() != null) select.setFrom(source(select.getFrom(), ctes, parents, sources));
        Map<String, RegisteredTable> visible = new LinkedHashMap<>(parents);
        visible.putAll(sources);
        Set<String> aliases = new HashSet<>();
        for (SqlNode projection : select.getSelectList())
            if (projection.getKind() == SqlKind.AS) aliases.add(key(SqlTrees.outputName(projection)));
        Set<SqlNode> preserved = Collections.newSetFromMap(new IdentityHashMap<>());
        SqlTrees.collectAliasReferences(order == null ? select.getOrderList() : order.orderList, aliases, preserved);
        SqlTrees.collectAliasReferences(select.getGroup(), aliases, preserved);
        SqlTrees.collectAliasReferences(select.getHaving(), aliases, preserved);

        SqlShuttle resolver = new SqlShuttle() {
            @Override public SqlNode visit(SqlIdentifier id) {
                if (id.isStar() || preserved.contains(id)) return id;
                String column = id.names.get(id.names.size() - 1);
                if (id.names.size() > 1) {
                    RegisteredTable table = visible.get(key(id.names.get(id.names.size() - 2)));
                    if (table == null) return id; // derived/CTE columns keep their logical aliases
                    return table.physicalColumnFor(column).<SqlNode>map(physical -> new SqlIdentifier(
                            List.of(id.names.get(id.names.size() - 2), physical), id.getParserPosition())).orElse(id);
                }
                Set<String> physical = new LinkedHashSet<>();
                sources.values().stream().filter(Objects::nonNull)
                        .forEach(table -> table.physicalColumnFor(column).ifPresent(physical::add));
                if (physical.size() > 1)
                    throw new UnsupportedSqlException("ambiguous logical column '" + column + "'; qualify its source");
                return physical.isEmpty() ? id : new SqlIdentifier(physical.iterator().next(), id.getParserPosition());
            }
            @Override public SqlNode visit(SqlCall call) {
                if (translated.contains(call)) return call;
                if (call instanceof SqlSelect || call instanceof SqlWith || call instanceof SqlOrderBy)
                    return query(call, ctes, visible);
                if (call.getKind() == SqlKind.AS) {
                    return replaceAliasedSource(call, call.operand(0).accept(this));
                }
                return super.visit(call);
            }
        };
        SqlNodeList projections = new SqlNodeList(select.getParserPosition());
        for (SqlNode projection : select.getSelectList()) {
            SqlNode renamed = projection.accept(resolver);
            if (projection instanceof SqlIdentifier id && !id.isStar()
                    && !CalciteSql.unparse(projection).equals(CalciteSql.unparse(renamed))) {
                renamed = SqlStdOperatorTable.AS.createCall(projection.getParserPosition(), renamed,
                        new SqlIdentifier(id.names.get(id.names.size() - 1), projection.getParserPosition()));
            }
            projections.add(renamed);
        }
        select.setSelectList(projections);
        if (select.getWhere() != null) select.setWhere(select.getWhere().accept(resolver));
        if (select.getGroup() != null) select.setGroupBy((SqlNodeList) select.getGroup().accept(resolver));
        if (select.getHaving() != null) select.setHaving(select.getHaving().accept(resolver));
        // JOIN conditions live in FROM and must use this scope's bindings, not those of an inner SELECT.
        if (select.getFrom() != null) select.setFrom(select.getFrom().accept(resolver));
        Set<String> times = sourceTimes(select.getFrom(), sources);
        translator.applyTimeBucketingIfGrouped(select, times);
        inputTimes.put(select, times);
        projectedTimes.put(select, rawTimeProjections(select, times));
        translated.add(select);
        if (order == null) {
            if (select.getOrderList() != null) select.setOrderBy((SqlNodeList) select.getOrderList().accept(resolver));
            return select;
        }
        SqlOrderBy result = new SqlOrderBy(order.getParserPosition(), select,
                (SqlNodeList) order.orderList.accept(resolver), order.offset, order.fetch);
        translated.add(result);
        return result;
    }

    private Set<String> outputTimes(SqlNode query) {
        if (query instanceof SqlOrderBy order) return outputTimes(order.query);
        if (query instanceof SqlWith with) return outputTimes(with.body);
        return projectedTimes.getOrDefault(query, Set.of());
    }

    // A column list binds by position, even when two inner expressions have the same label.
    private Set<String> renamedTimes(SqlNode relation, List<SqlNode> names) {
        if (relation instanceof SqlOrderBy order) return renamedTimes(order.query, names);
        if (relation instanceof SqlWith with) return renamedTimes(with.body, names);
        if (!(relation instanceof SqlSelect select) || select.getSelectList().size() != names.size()) return Set.of();
        var times = inputTimes.getOrDefault(select, Set.of());
        Set<String> result = new HashSet<>();
        for (int index = 0; index < names.size(); index++) {
            var expression = SqlTrees.stripAlias(select.getSelectList().get(index));
            if (expression instanceof SqlIdentifier id) {
                if (id.isStar()) return Set.of();
                if (times.stream().anyMatch(SqlTrees.lastName(id)::equalsIgnoreCase)) {
                    result.add(((SqlIdentifier) names.get(index)).getSimple());
                }
            }
        }
        return result;
    }

    private Set<String> sourceTimes(SqlNode from, Map<String, RegisteredTable> sources) {
        if (sources.size() != 1 || from instanceof SqlJoin) return Set.of();
        if (from instanceof SqlCall call && call.getKind() == SqlKind.AS && call.operandCount() > 2) {
            return renamedTimes(call.operand(0), call.getOperandList().subList(2, call.operandCount()));
        }
        RegisteredTable table = sources.values().iterator().next();
        if (table != null) return table.physicalTimeColumns();
        SqlNode relation = SqlTrees.stripAlias(from);
        if (relation instanceof SqlIdentifier id && id.isSimple()) {
            return cteTimes.getOrDefault(key(id.getSimple()), Set.of());
        }
        return outputTimes(relation);
    }

    // Only raw columns carry time lineage. A computed label or an already bucketed
    // projection must not acquire a new grouping step in an outer query.
    private static Set<String> rawTimeProjections(SqlSelect select, Set<String> times) {
        if (times.isEmpty()) return Set.of();
        Set<String> outputs = new HashSet<>();
        for (SqlNode item : select.getSelectList()) {
            if (!(SqlTrees.stripAlias(item) instanceof SqlIdentifier id)) continue;
            if (id.isStar()) outputs.addAll(times);
            else if (times.stream().anyMatch(SqlTrees.lastName(id)::equalsIgnoreCase)) {
                outputs.add(SqlTrees.outputName(item));
            }
        }
        return outputs;
    }

    private SqlNode source(SqlNode node, Set<String> ctes, Map<String, RegisteredTable> parents,
                           Map<String, RegisteredTable> sources) {
        if (node instanceof SqlJoin join) {
            join.setLeft(source(join.getLeft(), ctes, parents, sources));
            join.setRight(source(join.getRight(), ctes, parents, sources));
            return join;
        }
        SqlNode relation = node;
        SqlIdentifier alias = null;
        boolean explicitColumns = node instanceof SqlCall call && node.getKind() == SqlKind.AS && call.operandCount() > 2;
        if (node.getKind() == SqlKind.AS && node instanceof SqlCall as) {
            relation = as.operand(0);
            alias = as.operand(1);
        }
        if (relation instanceof SqlIdentifier table) {
            if (!table.isSimple()) {
                if (alias != null) sources.put(key(alias.getSimple()), null);
                return node;
            }
            String name = table.getSimple();
            if (ctes.contains(key(name))) {
                RegisteredTable passthrough = wildcardRelations.get(key(name));
                sources.put(key(alias == null ? name : alias.getSimple()), explicitColumns ? null : passthrough);
                return node;
            }
            RegisteredTable registered = catalog.findByLogicalName(name).orElseThrow(() ->
                    new UnsupportedSqlException("no registered table for logical name '" + name + "'"));
            String sentinel = sentinelPrefix + "_" + paths.size();
            paths.put(sentinel, SqlTrees.deltaSource(registered.deltaPath()));
            SqlIdentifier binding = alias == null ? table : alias;
            sources.put(key(binding.getSimple()), explicitColumns ? null : registered);
            SqlNode physical = new SqlIdentifier(sentinel, SqlParserPos.ZERO);
            return alias == null ? SqlStdOperatorTable.AS.createCall(node.getParserPosition(), physical, binding)
                    : replaceAliasedSource((SqlCall) node, physical);
        }
        RegisteredTable passthrough = passthroughTable(relation, ctes);
        SqlNode nested = query(relation, ctes, parents);
        sources.put(key(alias == null ? "__derived" : alias.getSimple()), explicitColumns ? null : passthrough);
        return alias == null ? nested : replaceAliasedSource((SqlCall) node, nested);
    }

    private static SqlNode replaceAliasedSource(SqlCall call, SqlNode source) {
        SqlNode[] operands = call.getOperandList().toArray(SqlNode[]::new);
        operands[0] = source;
        return call.getOperator().createCall(call.getParserPosition(), operands);
    }

    private RegisteredTable passthroughTable(SqlNode relation, Set<String> ctes) {
        SqlNode root = relation instanceof SqlOrderBy order ? order.query : relation;
        if (!(root instanceof SqlSelect select) || select.getSelectList().size() != 1
                || !(select.getSelectList().get(0) instanceof SqlIdentifier star) || !star.isStar()) return null;
        SqlNode source = SqlTrees.stripAlias(select.getFrom());
        if (source instanceof SqlIdentifier table && table.isSimple()) {
            // An explicitly projected CTE shadows the catalog even without a wildcard mapping.
            String name = key(table.getSimple());
            if (ctes.contains(name)) return wildcardRelations.get(name);
            return catalog.findByLogicalName(table.getSimple()).orElse(null);
        }
        return source == null ? null : passthroughTable(source, ctes);
    }

    private static String key(String value) { return value.toLowerCase(Locale.ROOT); }
}
