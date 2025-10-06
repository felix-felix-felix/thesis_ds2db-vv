package org.example.sql;

import org.example.conf.Config;
import org.example.connection.Executors.QueryExecutor;
import org.example.util.FileUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.google.common.primitives.Ints.min;


/**
 * SqlQuerey parses SQL queries involving multiple sources.
 * Supported SQL structure:
 *   SELECT <source>.<column> [AS alias], ...
 *     - Variables must be fully qualified using the source or its alias.
 *     - Example: SELECT kafka1.orders.id, kafka1.orders.amount AS amt
 *   FROM <system>.<db|topic>.<table|stream> [AS alias], ...
 *     - Source format must be: system.db.table OR system.topic.stream
 *     - Example: FROM kafka1.sales.transactions AS t
 *   JOIN <system>.<db|topic>.<table|stream> [AS alias]
 *     ON <source1>.<field1> = <source2>.<field2>
 *   WHERE <condition> [AND|OR <condition>] ...
 *     - Only basic comparisons supported
 *      e.g., col1 :=: col2 or col1 :=: literal,
 *      with literal being string or numeric,
 *      literal can only be on the right side
 *      and :=: in [=, !=, <, <=, >, >=])
 *   GROUP BY <source>.<column>, ...
 *   ORDER BY <source>.<column>, ...
 *   LIMIT <integer>
 *   TIMEOUT <float>
 * Notes:
 * - SELECT and FROM are mandatory
 * - Every query must define a limit of tuples or a timeout
 * - JOIN, WHERE, GROUP BY, ORDER BY are optional
 * - Nested queries, functions, and subqueries are not supported
 * - OR binds stronger than AND e.g. x AND y OR z is x AND (y OR z)
 * - () are not supported
 */
public class SqlQuerey implements Sql{
    private static final Logger log = LoggerFactory.getLogger(SqlQuerey.class);
    private final Config config = new Config();
    private final String sqlQuery;
    private final List<Variable> select  = new ArrayList<>();
    private List<Table> from = new ArrayList<>();
    private Join join;
    private Conditions where;
    private final List<Variable> groupBy = new ArrayList<>();
    private final List<Variable> orderBy = new ArrayList<>();
    private Integer limit;
    private List<Subquery> subquery = new ArrayList<>();
    private Table joinSource;
    private Table joinTarget;
    private JoinType joinType;
    private Float timeout;


    public void setJoinSide(Table target) {
        try {
            assert from.size() == 2;
        } catch (Exception e) {
            log.error("Failed to set join side, from does not contain two tables", e);
            return;
        }
        joinTarget = from.stream().filter(s-> s.equals(target)).findFirst().orElse(null);
        if (from.size() > 1) {
            joinSource = from.stream().filter(s-> !s.equals(target)).findFirst().orElse(null);
        } else {
            joinSource = join.leftSource == joinSource ? join.rightSource : join.leftSource;
        }
        assert joinSource != null && joinTarget != null;
    }
    public void setJoinSide(int i){
        try {
            assert i == 1 || i == 2;
        } catch (Exception e) {
            log.error("Failed to set join side, indes mus be 1 or 2", e);
            return;
        }
        setJoinSide(from.get(i-1));
    }
    public void setJoinType(JoinType joinType) {
        this.joinType = joinType;
    }
    public boolean isSemiJoin() {
        return joinType == JoinType.SEMIJOIN;
    }
    public boolean isJoinSide(Table table) {
        return joinSource == table;
    }
    public Table getJoinSource() {
        return joinSource;
    }
    public Table getJoinTarget() {
        return joinTarget;
    }

    public String getSqlQuery() {
        return sqlQuery;
    }
    @Override
    public List<Variable> getSelect() {
        return select;
    }

    @Override
    public List<String> getSelectNames(boolean withPrefix) {
        return select.stream().map(withPrefix ? Variable::getName : Variable::getNameWithoutPrefix).collect(Collectors.toList());
    }

    @Override
    public List<String> getSelectAlias() {
        return select.stream().map(Variable::getAlias).collect(Collectors.toList());
    }

    @Override
    public List<Table> getFrom() {
        return from;
    }
    public List<String> getFromNames() {
        return from.stream().map(Table::getName).collect(Collectors.toList());
    }
    public List<String> getFromAlias() {
        return from.stream().map(Table::getAlias).collect(Collectors.toList());
    }
    public String getFromAlias(String tableName) {
        return from.stream()
                .filter(s -> s.getName().equals(tableName))
                .findFirst()
                .map(table -> {
                    String alias = table.getAlias();
                    if (alias == null || alias.isEmpty()) {
                        return table.getSystem() + "." + table.getDb() + "." + table.getName();
                    } else {
                        return alias;
                    }
                })
                .orElse("");
    }


    public void replaceTableName(Table table, String newTableName) {
        from = from.stream().map(s->s.equals(table) ? new Table(s.getSystem(),  s.getDb(), newTableName, s.getAlias()) : s).toList();
        subquery = subquery.stream().map(s-> s.getSource().equals(table) ?  s.setSource(new Table(s.getSource().getSystem(),  s.getSource().getDb(), newTableName, s.getSource().getAlias())) : s).toList();
        join.leftSource = join.leftSource.equals(table) ? new Table(join.leftSource.getSystem(), join.leftSource.getDb(), newTableName, join.leftSource.getAlias()) : join.leftSource;
        join.rightSource = join.rightSource.equals(table) ? new Table(join.rightSource.getSystem(), join.rightSource.getDb(), newTableName, join.rightSource.getAlias()) : join.rightSource;
        if(joinSource != null) {
            joinSource = joinSource.equals(table) ? new Table(joinSource.getSystem(), joinSource.getDb(), newTableName, joinSource.getAlias()) : joinSource;
        }
        if(joinTarget != null) {
            joinTarget = joinTarget.equals(table) ? new Table(joinTarget.getSystem(), joinTarget.getDb(), newTableName, joinTarget.getAlias()) : joinTarget;

        }

    }
    public void replaceTableName(String tableName, String newTableName) {
        from = from.stream().map(s->s.getName().equals(tableName) ? new Table(s.getSystem(),  s.getDb(), newTableName, s.getAlias()) : s).toList();
        subquery = subquery.stream().map(s-> s.getSource().getName().equals(tableName) ?  s.setSource(new Table(s.getSource().getSystem(),  s.getSource().getDb(), newTableName, s.getSource().getAlias())) : s).toList();
        join.leftSource = join.leftSource.getName().equals(tableName) ? new Table(join.leftSource.getSystem(), join.leftSource.getDb(), newTableName, join.leftSource.getAlias()) : join.leftSource;
        join.rightSource = join.rightSource.getName().equals(tableName) ? new Table(join.rightSource.getSystem(), join.rightSource.getDb(), newTableName, join.rightSource.getAlias()) : join.rightSource;
        joinSource = joinSource.getName().equals(tableName) ? new Table(joinSource.getSystem(), joinSource.getDb(), newTableName, joinSource.getAlias()) : joinSource;
        joinTarget = joinTarget.getName().equals(tableName) ? new Table(joinTarget.getSystem(), joinTarget.getDb(), newTableName, joinTarget.getAlias()) : joinTarget;
    }
    public Join getJoin() {
        return join;
    }
    public String getWhere(boolean withPrefix) {
        if (withPrefix) {
            StringBuilder where = new StringBuilder();
            List<Condition> conditions = getWhere() != null ? getWhere().getConditions() : List.of();
            List<String> andOrs = getWhere() != null ? getWhere().getAndOrs() : List.of();
            for (int i = 0; i < conditions.size(); i++) {
                Condition condition = conditions.get(i);
                String leftVar = condition.getLeftVar().getName();
                String rightVar = condition.getRightVar().getName();
                String operator = condition.getOperator();
                String andOr = i < conditions.size() - 1 ? " " + andOrs.get(i) + " "  : "";
                where.append(leftVar).append(" ").append(operator).append(" ").append(rightVar).append(andOr);
            }
            return where.toString();
        }
        return where.toString();
    }
    @Override
    public Conditions getWhere() {
        return where;
    }

    @Override
    public void setWhere(Conditions conditions) {
    }

    public String getWhereExsits() { return where.toString(); }
    public List<Variable> getGroupBy() {
        return groupBy;
    }
    public List<Variable> getOrderBy() {
        return orderBy;
    }
    public List<Subquery> getSubquery() {
        return subquery;
    }
    public Integer getLimit() {
        return limit;
    }
    public Float getTimeout() {
        return timeout;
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
        String pattern = "(?i)from\\s+(.+?)(?=\\bjoin\\b|\\bwhere\\b|\\bgroup\\s+by\\b|\\border\\s+by\\b|\\blimit\\b|\\btimeout\\b|$)";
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
            assert !from.isEmpty() && from.size() <= 2;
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
            Table leftTable = from.getFirst();

            join = new Join(leftTable, leftVar, rightTable, rightVar);
            if (!from.contains(rightTable)) {
                from.add(rightTable);
            }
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
        String pattern = "(?i)where\\s+(.+?)(?=\\bgroup\\s+by\\b|\\border\\s+by\\b|\\blimit\\b|\\btimeout\\b|$)";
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
                    //System.out.println(left);
                    //System.out.println(right);

                    Variable leftVar = new Variable(left);

                    Variable rightVar;
                    if (right.trim().endsWith(";")) {
                        right = right.substring(0, right.length() - 1);
                    }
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
        String pattern = "(?i)group\\s+by\\s+(.+?)(?=\\border\\s+by\\b|\\blimit\\b|\\btimeout\\b|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String groupPart = matcher.group(1).trim();
            for (String col : groupPart.split(",")) {
                groupBy.add(new Variable(col.trim()));
            }
        }
    }

    private void extractOrderBy() {
        String pattern = "(?i)order\\s+by\\s+(.+?)\\s*(\\blimit\\b|\\btimeout\\b|;|$)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            String orderPart = matcher.group(1).trim();
            for (String col : orderPart.split(",")) {
                orderBy.add(new Variable(col.trim()));
            }
        }
    }
    private void extractLimit() {
        String pattern = "(?i)\\blimit\\s+(\\d+)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            this.limit = Integer.parseInt(matcher.group(1));
        }
    }
    private void extractTimeout() {
        String pattern = "(?i)\\btimeout\\s+(\\d+(?:\\.\\d+)?)";
        Matcher matcher = Pattern.compile(pattern).matcher(sqlQuery);
        if (matcher.find()) {
            this.timeout = Float.parseFloat(matcher.group(1));
        } else {
            this.timeout = config.getDefaultTimeOut();
        }
    }
    public String toStringTrino() {
        String select = String.join(", ", getSelectNames(true));
      String from = this.join.leftSource.toString();
      String join = this.join.toString();
      String where = this.where == null ? "" : " WHERE " + getWhere(true);
      String groupBy = this.groupBy.isEmpty() ? "" : " GROUP BY " + this.groupBy.stream().map(Variable::toString).collect(Collectors.joining(", "));
      String orderBy = this.orderBy.isEmpty() ? "" : " ORDER BY " + this.orderBy.stream().map(Variable::toString).collect(Collectors.joining(", "));
      String limit = this.limit == null ? "" : " LIMIT " + this.limit;
      String query = String.format("SELECT %s FROM %s %s%s%s%s%s;", select, from, join, where, groupBy, orderBy, limit);
      return query;
    }
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT\n");
        for (Variable v : select) sb.append("  ").append(v).append("\n");

        sb.append("FROM\n");
        for (Table t : from) sb.append("  ").append(t).append("\n");

        if (join != null) {
            sb.append("\n  ").append(join).append("\n");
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
        if (limit != null) {
            sb.append("LIMIT ").append(limit).append("\n");
        }

        return sb.toString();
    }

    @Override
    public void execute(QueryExecutor queryExecutor) throws Exception {
        throw new RuntimeException(" not implemented yet");
    }

    @Override
    public void setWhere(Object o) {

    }

    private boolean isVariableFromTable(Variable var, Table table) {
        return var.getName().startsWith(table.getAlias() != null ? table.getAlias() : table.getName())
                || var.getPrefix().startsWith(table.getAlias() != null ? table.getAlias() : table.getName());
    }
    private void parseWhereJoin() {
        if (from.size() < 2 || where == null || where.getConditions().isEmpty()) return;

        List<Condition> conditions = where.getConditions();
        for (Condition cond : conditions) {
            Variable left = cond.getLeftVar();
            Variable right = cond.getRightVar();

            if (left.isLiteral() || right.isLiteral()) continue;

            String prefixLeft = left.getPrefix().split("\\.")[0];
            String prefixRight = right.getPrefix().split("\\.")[0];

            if (!prefixLeft.equals(prefixRight)) {
                if (this.join != null) {
                    log.warn("Multiple implicit joins found. Only one JOIN is supported. Skipping additional.");
                    return;
                }

                Table leftTable = from.stream()
                        .filter(t -> prefixLeft.equals(t.getAlias()) || prefixLeft.equals(t.getName()))
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException("Left table not found for prefix: " + prefixLeft));

                Table rightTable = from.stream()
                        .filter(t -> prefixRight.equals(t.getAlias()) || prefixRight.equals(t.getName()))
                        .findFirst()
                        .orElse(null);

                if (rightTable == null) {
                    log.warn("Right table not found in FROM clause for prefix: " + prefixRight);
                    continue;
                }

                this.join = new Join(leftTable, left, rightTable, right);
                //where.remove(cond);
                log.info("Implicit join converted to explicit JOIN: " + this.join);
            }
        }
        if (join != null) {
            if (!from.contains(join.getLeftSource())) {
                from.add(join.getLeftSource());
            }
            if (!from.contains(join.getRightSource())) {
                from.add(join.getRightSource());
            }
            Condition joinCond = new Condition(join.getLeftVar(), join.getRightVar(), "=");
          //  if (!conditions.contains(joinCond)) conditions.add(joinCond);
        }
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

            log.info("join " + join.getLeftSource() + " " + join.getRightSource() + " " + matchedCond);
            if (join != null) {
                boolean leftIsFromTable = join.getLeftSource().equals(table);
                boolean rightIsFromTable = join.getRightSource().equals(table);
                log.debug("left is join {} right: {}", leftIsFromTable, rightIsFromTable);
                if (!vars.contains(join.getLeftVar()) && leftIsFromTable) {
                    vars.add(join.getLeftVar());
                }
                if (!vars.contains(join.getRightVar()) && rightIsFromTable ) {
                    vars.add(join.getRightVar());
                }
            }
            if (limit != null && timeout != null) {
                subquery.add(new Subquery(table, vars, matchedCond, limit, timeout));
            } else if (timeout != null) {
                subquery.add(new Subquery(table, vars, matchedCond, timeout));
            } else if (limit != null) {
                subquery.add(new Subquery(table, vars, matchedCond, limit));
            } else {
                subquery.add(new Subquery(table, vars, matchedCond));
            }
        }
    }

    private void parse() {
        String lowerSql = sqlQuery.toLowerCase().trim();
        if (lowerSql.endsWith(";")) {
            lowerSql = lowerSql.substring(0, lowerSql.length() - 1);
        }

        if (!lowerSql.contains("select") || !lowerSql.contains("from")) {
            System.err.println("Error: SQL query must contain SELECT and FROM clauses.");
            System.exit(1);
        }
        try {
            log.info("SQL query: " + sqlQuery);
            extractSelect();
            log.info("Select statement: " + select);
            extractFrom();
            log.info("From statement: " + from);
            extractJoin();
            log.info(join != null ? "Join statement: " + join : "No Join statement");
            extractWhere();
            log.info(where != null ? "Where statement: " + where : "No Where statement");
            parseWhereJoin();
            log.info("Disambiguated Join and Where statement: from " + from + " where " + where + " and join" + join);
            extractGroupBy();
            log.info(!groupBy.isEmpty()? "Group by statement: " + groupBy: "No Group by statement");
            extractOrderBy();
            log.info(!orderBy.isEmpty() ? "OrderBy statement: " + orderBy : "No OrderBy statement");
            extractLimit();
            log.info(limit != null ? "Limit clause: " + limit : "No Limit clause");
            extractTimeout();
            log.info(timeout != null ? "Timeout statement: " + timeout : "No Timeout statement");
            assert limit != null || timeout != null;
            extractSubqueries();
            log.info("Subqueries:\n" + subquery);
        } catch (Exception e) {
            System.err.println("Failed to parse SQL: " + e.getMessage());
            System.exit(1);
        }
    }

    public String debug(boolean loging) {
        StringBuilder debugOutput = new StringBuilder();

        debugOutput.append("SqlQuery:\n").append(sqlQuery).append("\n");
        debugOutput.append("Select statement:\n").append(select).append("\n");
        debugOutput.append("Get select statement:\n").append(getSelect()).append("\n");
        debugOutput.append("Get select name with prefix:\n").append(getSelectNames(true)).append("\n");
        debugOutput.append("Get select name without prefix:\n").append(getSelectNames(false)).append("\n");
        debugOutput.append("Get select alias :\n").append(getSelectAlias()).append("\n");
        debugOutput.append("From statement:\n").append(from).append("\n");
        debugOutput.append("Get From statement:\n").append(getFrom()).append("\n");
        debugOutput.append("Get FRom names:\n").append(getFromNames()).append("\n");
        debugOutput.append("Get From Alias:\n").append(getFromAlias()).append("\n");
        debugOutput.append("Join statement:\n").append(join).append("\n");
        debugOutput.append("Get Join statement:\n").append(getJoin()).append("\n");
        debugOutput.append("Where statement:\n").append(where).append("\n");
        debugOutput.append("Get Where statement:\n").append(getWhere()).append("\n");
        debugOutput.append("Group by statement:\n").append(groupBy).append("\n");
        debugOutput.append("Get Group by statement:\n").append(getGroupBy()).append("\n");
        debugOutput.append("OrderBy statement:\n").append(orderBy).append("\n");
        debugOutput.append("Get OrderBy statement:\n").append(getOrderBy()).append("\n");
        debugOutput.append("Subqueries:\n").append(subquery).append("\n");
        debugOutput.append("Get Subquery statement:\n").append(getSubquery()).append("\n");

        if (loging) {
           log.debug(debugOutput.toString()); // or use a logger
        }

        return debugOutput.toString();
    }


    public static void main(String[] args) {
         String path =  "/home/felix/Documents/tuBerlin/hws24/ba/thesis_ds2db-vv/client/client/src/main/java/org/example/delegationEngine/testQueries/queries.sql";
         try {
             String scriptsTxt =  FileUtil.fileToString(path);
             List<String> scripts = new ArrayList<>();
             scripts = List.of(scriptsTxt.split(";"));
             scripts = scripts.subList(0, scripts.size() - 1);
             for (String script : scripts) {
                 try {

                     SqlQuerey query = new SqlQuerey(script);
                 }catch (Exception e) {
                     e.printStackTrace();
                     break;
                 }
             }
         } catch (Exception e) {
             System.err.println("Failed to parse SQL: " + e.getMessage());
         }
    }

    public Object getJoinType() {
        return joinType;
    }
}
