package org.example.sql;

import org.example.connection.QueryExecutor;
import org.example.delegationEngine.DelegationEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;


/**
 * SqlQuerey parses SQL queries involving multiple sources.
 *
 * Supported SQL structure:
 *
 *   SELECT <source>.<column> [AS alias], ...
 *     - Variables must be fully qualified using the source or its alias.
 *     - Example: SELECT kafka1.orders.id, kafka1.orders.amount AS amt
 *
 *   FROM <system>.<db|topic>.<table|stream> [AS alias], ...
 *     - Source format must be: system.db.table OR system.topic.stream
 *     - Example: FROM kafka1.sales.transactions AS t
 *
 *   JOIN <system>.<db|topic>.<table|stream> [AS alias]
 *     ON <source1>.<field1> = <source2>.<field2>
 *
 *   WHERE <condition> [AND|OR <condition>] ...
 *     - Only basic comparisons supported
 *      e.g., col1 :=: col2 or col1 :=: literal,
 *      with literal being string or numeric,
 *      literal can only be on the right side
 *      and :=: in [=, !=, <, <=, >, >=])
 *
 *   GROUP BY <source>.<column>, ...
 *   ORDER BY <source>.<column>, ...
 *
 * Notes:
 * - SELECT and FROM are mandatory
 * - JOIN, WHERE, GROUP BY, ORDER BY are optional
 * - Nested queries, functions, and subqueries are not supported
 * - OR binds stronger than AND e.g. x AND y OR z is x AND (y OR z)
 * - () are not supported
 */
public class SqlQuerey implements Sql{
    private static final Logger log = LoggerFactory.getLogger(SqlQuerey.class);
    private final String sqlQuery;
    private List<Variable> select  = new ArrayList<>();
    private final List<Table> from = new ArrayList<>();
    private Join join;
    private Conditions where;
    private List<Variable> groupBy = new ArrayList<>();
    private List<Variable> orderBy = new ArrayList<>();
    private List<Subquery> subquery = new ArrayList<>();


    public String getSqlQuery() {
        return sqlQuery;
    }
    @Override
    public List<Variable> getSelect() {
        return select;
    }

    @Override
    public List<String> getSelectNames() {
        return select.stream().map(Variable::getName).collect(Collectors.toList());
    }

    @Override
    public List<String> getSelectAlias() {
        return select.stream().map(Variable::getAlias).collect(Collectors.toList());
    }

    @Override
    public List<Table> getFrom() {
        return from;
    }
    public Join getJoin() {
        return join;
    }
    @Override
    public Conditions getWhere() {
        return where;
    }
    public List<Variable> getGroupBy() {
        return groupBy;
    }
    public List<Variable> getOrderBy() {
        return orderBy;
    }
    public List<Subquery> getSubquery() {
        return subquery;
    }


    public SqlQuerey(String sqlQuery){
        this.sqlQuery = sqlQuery.replaceAll("\n", " ").replaceAll("\\s+", " ").trim();
        parse();
    }


    private void extractSelect() {
        String pattern = "(?i)select\\s+(.+?)\\s+from\\b";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String selectPart = matcher.group(1).trim();
            for (String col : selectPart.split(",")) {
                if (col.toLowerCase().contains("as")) {
                    String[] var = col.split("as|AS");
                    select.add(new Variable(var[0].trim(), var[1].trim()));
                } else {
                    select.add(new Variable(col.trim()));
                }
            }
        } else {
            throw new RuntimeException("Missing SELECT clause.");
        }
    }

    private void extractFrom() {
        String pattern = "(?i)from\\s+(.+?)(?=\\bjoin\\b|\\bwhere\\b|\\bgroup\\s+by\\b|\\border\\s+by\\b|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String fromPart = matcher.group(1).trim();
            for (String obj: fromPart.split(",")) {
                String[] var_alias = obj.split("as|AS");
                String[] var = var_alias[0].split("\\.");
                if (var.length == 3) {
                    if (var_alias.length == 2) {
                       from.add(new Table(var[0].trim(), var[1].trim(), var[2].trim(), var_alias[1].trim()));
                    } else {
                        from.add(new Table(var[0].trim(), var[1].trim(), var[2].trim()));
                    }
                }
            }
        } else {
            throw new RuntimeException("Missing FROM clause.");
        }
    }


    private void extractJoin() {
        String pattern = "(?i)join\\s+(\\S+)\\s+(?:as\\s+)?(\\w+)?\\s+on\\s+(\\S+)\\s*=\\s*(\\S+)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String tablePart = matcher.group(1).trim();
            String alias = matcher.group(2) != null ? matcher.group(2).trim() : null;
            String leftSide = matcher.group(3).trim();
            String rightSide = matcher.group(4).trim();

            String[] parts = tablePart.split("\\.");
            if (parts.length != 3) throw new RuntimeException("JOIN source must be in system.db.table format");

            Table rightTable = new Table(parts[0], parts[1], parts[2], alias);
            Variable leftVar = new Variable(leftSide);
            Variable rightVar = new Variable(rightSide);

            // Assume first table in FROM is left source
            if (from.isEmpty()) throw new RuntimeException("No FROM table to join on");
            Table leftTable = from.get(0);

            join = new Join(leftTable, leftVar, rightTable, rightVar);
        }
    }
    /*
    private void extractWhere() {
        String pattern = "(?i)where\\s+(.+?)(?=\\bgroup\\s+by\\b|\\border\\s+by\\b|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            List<Condition> conditions = new ArrayList<>();
            List<String> andOr = new ArrayList<>();
            String whereClause = matcher.group(1).trim();
            for (String clause : whereClause.split("AND|and|OR|or")) {
                log.debug("clause " + clause);
                String[] literals = clause.trim().split("\\s");
                try {
                    //assert literals.length == 3;
                    for (int i = 0; i < literals.length; i++) {
                        log.debug("clause " + i + ": " + literals[i]);
                    }
                    Variable leftVar = new Variable(literals[0]);
                    log.debug("leftVar " + leftVar);
                    Variable rightVar = new Variable(literals[2]);
                    log.debug("rightVar " + rightVar);
                    Condition c = new Condition(leftVar, rightVar, literals[1]);
                    log.debug("Condition " + c.toString());
                    conditions.add(c);
                } catch (Exception e) {
                    log.error("an error occured parsin " + clause + " : " + e.getMessage());
                }
            }
            pattern = "(?i)\\b(AND|OR)\\b";
            matcher = Pattern.compile(pattern).matcher(whereClause);
            while (matcher.find()) {
                andOr.add(matcher.group(1).trim().toLowerCase());
            }

            while (matcher.find()) {
                try {
                    andOr.add(matcher.group(1).trim());
                }catch (Exception e) {
                    log.error(e.getMessage());
                }
            }
        this.where = new Conditions(conditions, andOr);
        }
    }*/
    private void extractWhere() {
        String pattern = "(?i)where\\s+(.+?)(?=\\bgroup\\s+by\\b|\\border\\s+by\\b|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            List<Condition> conditions = new ArrayList<>();
            List<String> andOr = new ArrayList<>();
            String whereClause = matcher.group(1).trim();

            // Split on AND/OR while keeping them
            List<String> rawClauses = new ArrayList<>();
            Matcher splitMatcher = Pattern.compile("(?i)([^\\s].*?)(\\s+(AND|OR)\\s+|$)").matcher(whereClause);
            while (splitMatcher.find()) {
                String condition = splitMatcher.group(1).trim();
                rawClauses.add(condition);
                String logical = splitMatcher.group(3);
                if (logical != null) andOr.add(logical.trim().toUpperCase());
            }

            for (String clause : rawClauses) {
                log.debug("Parsing clause: " + clause);
                Matcher opMatcher = Pattern.compile("=|!=|<=|>=|<|>").matcher(clause);
                String[] rawParts = clause.trim().split("\\s+(=|!=|<=|>=|<|>)\\s*");
                List<String> parts = Arrays.stream(rawParts)
                        .filter(p -> p != null && !p.trim().isEmpty())
                        .map(String::trim)
                        .toList();
                if (parts.size() == 2 && opMatcher.find()) {
                    String left = parts.get(0);
                    String right = parts.get(1);
                    String op = opMatcher.group();

                    Variable leftVar = new Variable(left);

                    Variable rightVar;
                    if ((right.startsWith("'") && right.endsWith("'")) || right.matches("\\d+(\\.\\d+)?")) {
                        rightVar = new Variable(right, true);  // true: isLiteral
                    } else {
                        rightVar = new Variable(right);
                    }

                    Condition cond = new Condition(leftVar, rightVar, op);
                    conditions.add(cond);
                } else {
                    log.error("Failed to parse WHERE condition: " + clause);
                }

            }

            this.where = new Conditions(conditions, andOr);
        }
    }


    private void extractGroupBy() {
        String pattern = "(?i)group\\s+by\\s+(.+?)(?=\\border\\s+by\\b|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String groupPart = matcher.group(1).trim();
            for (String col : groupPart.split(",")) {
                groupBy.add(new Variable(col.trim()));
            }
        }
    }

    private void extractOrderBy() {
        String pattern = "(?i)order\\s+by\\s+(.+?)\\s*(;|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String orderPart = matcher.group(1).trim();
            for (String col : orderPart.split(",")) {
                orderBy.add(new Variable(col.trim()));
            }
        }
    }
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT\n");
        for (Variable v : select) sb.append("  ").append(v).append("\n");

        sb.append("FROM\n");
        for (Table t : from) sb.append("  ").append(t).append("\n");

        if (join != null) {
            sb.append("JOIN\n  ").append(join).append("\n");
        }

        if (where != null) {
            sb.append("WHERE\n  ").append(where).append("\n");
        }

        if (!groupBy.isEmpty()) {
            sb.append("GROUP BY\n");
            for (Variable v : groupBy) sb.append("  ").append(v).append("\n");
        }

        if (!orderBy.isEmpty()) {
            sb.append("ORDER BY\n");
            for (Variable v : orderBy) sb.append("  ").append(v).append("\n");
        }

        return sb.toString();
    }

    @Override
    public void execute(QueryExecutor queryExecutor) throws Exception {
        throw new RuntimeException(" not implemented yet");
    }

    private boolean isVariableFromTable(Variable var, Table table) {
        return var.getName().startsWith(table.getAlias() != null ? table.getAlias() : table.getName())
                || var.getPrefix().startsWith(table.getAlias() != null ? table.getAlias() : table.getName());
    }
    private void extractSubqueries() {
        for (Table table : from) {
            List<Variable> vars = new ArrayList<>();
            for (Variable v : select) {
                if (isVariableFromTable(v, table)) {
                    vars.add(v);
                }
            }
            Conditions matchedCond = new Conditions();
            if (where != null) {
                List<Condition> whereCond = where.getConditions();
                List<String> andOrs = where.getAndOrs();
                for (int i = 0; i < whereCond.size(); i++) {
                    Condition cond = whereCond.get(i);
                    boolean leftIsFromTable = isVariableFromTable(cond.getLeftVar(), table);
                    boolean rightIsFromTable = isVariableFromTable(cond.getRightVar(), table);

                    boolean leftIsScalar = !cond.getLeftVar().getName().contains(".");
                    boolean rightIsScalar = !cond.getRightVar().getName().contains(".");

                    if ((leftIsFromTable && rightIsScalar) || (rightIsFromTable && leftIsScalar)) {
                        if (matchedCond.toString().isEmpty()) {
                            matchedCond.add(cond);
                        } else {
                            matchedCond.add(cond, andOrs.get(i-1));
                        }
                    }
                    if (leftIsFromTable && !leftIsScalar && !vars.contains(cond.getLeftVar()) ){
                        vars.add(cond.getLeftVar());
                    }
                    if (rightIsFromTable && !rightIsScalar && !vars.contains(cond.getRightVar()) ){
                        vars.add(cond.getRightVar());
                    }
                }
            }

            subquery.add(new Subquery(table, vars, matchedCond));
        }
    }

    private void parse() {
        String lowerSql = sqlQuery.toLowerCase();

        if (!lowerSql.contains("select") || !lowerSql.contains("from")) {
            System.err.println("Error: SQL query must contain SELECT and FROM clauses.");
            System.exit(1);
        }
        try {
            log.info("SQL query: " + sqlQuery);
            extractSelect();
            log.info("Select statement: " + select.toString());
            extractFrom();
            log.info("From statement: " + from.toString());
            extractJoin();
            log.info(join != null ? "Join statement: " + join.toString() : "No Join statement");
            extractWhere();
            log.info(where != null ? "Where statement: " + where.toString() : "No Where statement");
            extractGroupBy();
            log.info(!groupBy.isEmpty()? "Group by statement: " + groupBy.toString(): "No Group by statement");
            extractOrderBy();
            log.info(!orderBy.isEmpty() ? "OrderBy statement: " + orderBy.toString() : "No OrderBy statement");
            extractSubqueries();
            log.info("Subqueries:\n" + subquery.toString());
        } catch (Exception e) {
            System.err.println("Failed to parse SQL: " + e.getMessage());
            System.exit(1);
        }
    }



    public static void main(String[] args) {
        String sql = "SELECT a.id AS aid, b.name as bname FROM kafka.sales.orders AS a, postgres.pgdb.products AS b WHERE a.product_id = b.id AND a.volume > 30 AND b.name != 'name1'";
        SqlQuerey sqlQuerey = new SqlQuerey(sql);
        System.out.println(sql);
        System.out.println(sqlQuerey.toString());
        System.out.println(sqlQuerey.getFrom().get(0).getName());
        System.out.println(sqlQuerey.getFrom().get(0).getDb());
        System.out.println(sqlQuerey.getFrom().get(0).getSystem());
        System.out.println(sqlQuerey.getFrom().get(1));
    }
}
