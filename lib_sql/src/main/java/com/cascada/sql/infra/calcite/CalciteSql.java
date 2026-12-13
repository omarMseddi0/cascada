package com.cascada.sql.infra.calcite;

import com.cascada.sql.infra.exceptions.UnsupportedSqlException;
import org.apache.calcite.config.Lex;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.dialect.SparkSqlDialect;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.validate.SqlConformanceEnum;

/**
 * The single Apache Calcite entry point for the SQL library — the Java analogue of
 * {@code sqlglot.parse_one(...)} / {@code ast.sql(dialect="spark")} used throughout the Python
 * {@code smart_cache} module.
 *
 * <p>Calcite replaces JSqlParser as the parsing/AST engine because, like sqlglot, it exposes a
 * full, navigable, transformable {@code SqlNode} tree and a dialect-aware unparser. Two services are
 * offered:
 *
 * <ul>
 *   <li>{@link #parseQuery(String)} — parse a {@code SELECT} (optionally wrapped in {@code ORDER BY /
 *       LIMIT}) into a {@code SqlNode}, using MySQL lexing (back-tick quoting, case-insensitive,
 *       case-preserving) and the lenient conformance so the customer's MySQL-flavoured SQL parses;</li>
 *   <li>{@link #parseExpression(String)} — parse a stand-alone boolean/scalar expression, the analogue
 *       of {@code sqlglot.parse_one("a >= 1 AND a <= 2")};</li>
 *   <li>{@link #unparse(SqlNode)} — render a node back to Spark SQL on a single line, quoting an
 *       identifier only when it truly needs it. Single-line, minimally-quoted output is required so the
 *       gap predicate stays {@code ts >= N AND ts <= M} (the cache-correctness oracle reads that shape).</li>
 * </ul>
 *
 * <p>Anything Calcite cannot parse is surfaced as {@link UnsupportedSqlException} so the caller
 * bypasses to Spark rather than caching a guess — identical to the Python try/except-and-bypass guard.
 */
public final class CalciteSql {

    /** Spark is the physical execution dialect; all generated SQL targets it. */
    public static final SqlDialect SPARK_DIALECT = new SparkSqlDialect(SparkSqlDialect.DEFAULT_CONTEXT.withIdentifierQuoteString("`")) {
        @Override
        public void unparseCall(SqlWriter writer, SqlCall call, int leftPrec, int rightPrec) {
            // Calcite prints a binary expression recursively. Equal-precedence left
            // operands can be emitted in order without changing the parse tree.
            if (!ExpressionShuttle.binary(call) || !samePrecedence(call.operand(0), call)
                    || writer.isAlwaysUseParentheses()) {
                super.unparseCall(writer, call, leftPrec, rightPrec);
                return;
            }
            var chain = new java.util.ArrayDeque<SqlCall>();
            SqlNode first = call;
            while (samePrecedence(first, call)) {
                var operator = (SqlCall) first;
                chain.push(operator);
                first = operator.operand(0);
            }
            var list = writer.startList(SqlWriter.FrameTypeEnum.SIMPLE);
            int precedence = call.getOperator().getLeftPrec();
            first.unparse(writer, leftPrec, precedence);
            while (!chain.isEmpty()) {
                var part = chain.pop();
                var operator = part.getOperator();
                writer.setNeedWhitespace(true);
                writer.sep(operator.getName());
                writer.setNeedWhitespace(true);
                part.operand(1).unparse(writer, operator.getRightPrec(), chain.isEmpty() ? rightPrec : precedence);
            }
            writer.endList(list);
        }

        private boolean samePrecedence(SqlNode node, SqlCall parent) {
            return ExpressionShuttle.binary(node)
                    && ((SqlCall) node).getOperator().getLeftPrec() == parent.getOperator().getLeftPrec();
        }

        @Override
        protected boolean identifierNeedsQuote(String identifier) {
            return !identifier.matches("[A-Za-z_][A-Za-z0-9_]*")
                    || super.identifierNeedsQuote(identifier);
        }
    };

    /**
     * MySQL lexing matches the customer's input dialect: back-tick quoting, case-insensitive name
     * resolution, but identifiers keep their original casing on the way out (so {@code appName} stays
     * {@code appName}). LENIENT conformance tolerates the looser grammar real queries use.
     */
    private static final SqlParser.Config PARSER_CONFIG = SqlParser.config()
            .withLex(Lex.MYSQL)
            .withConformance(SqlConformanceEnum.LENIENT);

    private static final java.util.function.Predicate<String> IS_RESERVED_IDENTIFIER =
            SqlParser.create("", PARSER_CONFIG).getMetadata()::isReservedWord;

    private CalciteSql() {
    }

    /** Parse a {@code SELECT} (possibly wrapped by {@code ORDER BY}/{@code LIMIT}) into a node. */
    public static SqlNode parseQuery(String sql) {
        try {
            return withReservedIdentifierRetry(sql, text -> SqlParser.create(text, PARSER_CONFIG).parseQuery());
        } catch (SqlParseException notParseable) {
            throw new UnsupportedSqlException("SQL did not parse; bypassing cache", notParseable);
        }
    }

    /** Parse a stand-alone expression (e.g. a WHERE predicate) into a node. */
    public static SqlNode parseExpression(String expression) {
        try {
            return withReservedIdentifierRetry(expression,
                    text -> SqlParser.create(text, PARSER_CONFIG).parseExpression());
        } catch (SqlParseException notParseable) {
            throw new UnsupportedSqlException("expression did not parse: " + expression, notParseable);
        }
    }

    /** True iff the SQL parses as a query — the Calcite analogue of the old {@code isParseable} check. */
    public static boolean isParseable(String sql) {
        try {
            withReservedIdentifierRetry(sql, text -> SqlParser.create(text, PARSER_CONFIG).parseStmt());
            return true;
        } catch (SqlParseException notParseable) {
            return false;
        }
    }

    /**
     * Parses {@code text}; on failure, retries once with reserved words that are used as column names
     * quoted. The original parser failure is reported when the retry does not help.
     */
    private static SqlNode withReservedIdentifierRetry(String text, CalciteParse parse) throws SqlParseException {
        String normalized = normalizeSparkSyntax(text);
        try {
            return parse.parse(normalized);
        } catch (SqlParseException notParseable) {
            String quoted = quoteReservedTimestampIdentifiers(normalized);
            if (!quoted.equals(normalized)) {
                try {
                    return parse.parse(quoted);
                } catch (SqlParseException stillNotParseable) {
                    // Preserve the original parser diagnostics.
                }
            }
            throw notParseable;
        }
    }

    private static final java.util.regex.Pattern SPARK_TOKENS = java.util.regex.Pattern.compile(
            "(?i)<=>|\\b(?:returns|result|year|at)\\b");

    /** Resolve Spark identifier contexts without changing interval units, functions or quoted text. */
    private static String normalizeSparkSyntax(String sql) {
        var tokens = SPARK_TOKENS.matcher(sql);
        if (!tokens.find()) return sql;
        boolean[] code = SqlTextScanner.codePositions(sql);
        StringBuilder result = new StringBuilder(sql.length());
        do {
            int start = tokens.start();
            if (!code[start]) continue;
            String word = tokens.group();
            if (word.equals("<=>")) {
                tokens.appendReplacement(result, " IS NOT DISTINCT FROM ");
                continue;
            }
            int next = SqlTextScanner.skipWhitespace(sql, code, tokens.end());
            if (next < sql.length() && sql.charAt(next) == '(') continue;
            int previous = start - 1;
            while (previous >= 0 && Character.isWhitespace(sql.charAt(previous))) previous--;
            if (previous < 0) continue;
            char prefix = sql.charAt(previous);
            int begin = previousWordStart(sql, start);
            boolean explicitAlias = begin >= 0 && sql.substring(begin, start).trim().equalsIgnoreCase("AS");
            if (explicitAlias || prefix == '.' || word.equalsIgnoreCase("returns") || word.equalsIgnoreCase("result")
                    || word.equalsIgnoreCase("year") && prefix == ','
                    || word.equalsIgnoreCase("at") && prefix == ')' && next < sql.length() && sql.charAt(next) == ',') {
                tokens.appendReplacement(result, "`" + word + "`");
            }
        } while (tokens.find());
        return tokens.appendTail(result).toString();
    }

    /** Calcite's MySQL lexer treats TIMESTAMP (and a bare VALUE) as reserved, including in column refs. */
    private static String quoteReservedTimestampIdentifiers(String sql) {
        boolean[] code = SqlTextScanner.codePositions(sql);
        StringBuilder result = new StringBuilder(sql.length());
        int index = 0;
        while (index < sql.length()) {
            char current = sql.charAt(index);
            if (!code[index] || !SqlTextScanner.isIdentifierStart(current)) {
                result.append(current);
                index++;
                continue;
            }
            int end = index + 1;
            while (end < sql.length() && code[end] && SqlTextScanner.isIdentifierPart(sql.charAt(end))) {
                end++;
            }
            String word = sql.substring(index, end);
            int next = SqlTextScanner.skipWhitespace(sql, code, end);
            if (word.equalsIgnoreCase("timestamp") && shouldQuoteTimestamp(sql, index, next)
                    || word.equalsIgnoreCase("value") && (next >= sql.length() || sql.charAt(next) != '(')) {
                result.append('`').append(word).append('`');
            } else {
                result.append(word);
            }
            index = end;
        }
        return result.toString();
    }

    private static boolean shouldQuoteTimestamp(String sql, int start, int next) {
        if (next < sql.length() && (sql.charAt(next) == '\'' || sql.charAt(next) == '(')) {
            return false;
        }
        int previous = previousWordStart(sql, start);
        if (previous >= 0 && sql.substring(previous, start).trim().equalsIgnoreCase("AS")
                && next < sql.length() && sql.charAt(next) == ')') {
            return false;
        }
        return true;
    }

    private static int previousWordStart(String sql, int end) {
        int index = end - 1;
        while (index >= 0 && Character.isWhitespace(sql.charAt(index))) {
            index--;
        }
        int wordEnd = index + 1;
        while (index >= 0 && SqlTextScanner.isIdentifierPart(sql.charAt(index))) {
            index--;
        }
        return wordEnd == index + 1 ? -1 : index + 1;
    }

    /** Render a node to single-line Spark SQL, quoting identifiers only when strictly necessary. */
    public static String unparse(SqlNode node) {
        var configuration = org.apache.calcite.sql.pretty.SqlPrettyWriter.config()
                .withDialect(SPARK_DIALECT)
                .withQuoteAllIdentifiers(false)
                .withClauseStartsLine(false)
                .withSelectListItemsOnSeparateLines(false)
                .withUpdateSetListNewline(false)
                .withIndentation(0)
                .withLineFolding(org.apache.calcite.sql.SqlWriterConfig.LineFolding.WIDE);
        var writer = new org.apache.calcite.sql.pretty.SqlPrettyWriter(configuration) {
            // Calcite emits the default BETWEEN modifier as a separator. Spark only
            // accepts the implicit form. Identifiers and literal text remain untouched.
            @Override public void sep(String separator) {
                if (!"ASYMMETRIC".equals(separator)) {
                    super.sep(separator);
                }
            }

            @Override public void identifier(String name, boolean quoted) {
                super.identifier(name, quoted || !name.matches("[A-Za-z_][A-Za-z0-9_]*")
                        || IS_RESERVED_IDENTIFIER.test(name.toUpperCase(java.util.Locale.ROOT)));
            }
        };
        node.unparse(writer, 0, 0);
        return writer.toString().trim();
    }
}

