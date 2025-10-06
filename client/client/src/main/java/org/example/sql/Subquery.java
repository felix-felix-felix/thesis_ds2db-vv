package org.example.sql;

import org.example.connection.Executors.QueryExecutor;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class Subquery implements Sql {
    private Table source = null;
    private List<Variable> variables = new ArrayList<>();
    private Float timeout;
    private Integer limit ;
    private Conditions conditions = null;
    private String whereExsits = "";
    public Subquery(Table source, List<Variable> variables, Conditions conditions) {
        this.source = source;
        this.variables = variables;
        this.conditions = conditions;
    }
    public Subquery(Table source, List<Variable> variables, Conditions conditions, int limit) {
        this(source, variables, conditions);
        this.limit = limit;
    }public Subquery(Table source, List<Variable> variables, Conditions conditions, int limit, float timeout) {
        this(source, variables, conditions, limit);
        this.timeout = timeout;
    }
    public Subquery(Table source, List<Variable> variables, Conditions conditions,  float timeout) {
        this(source, variables, conditions);
        this.timeout = timeout;
    }
    @Override
    public List<Variable> getSelect() {
        return variables;
    }


    @Override
    public List<String> getSelectNames(boolean withPrefix) {
        return variables.stream().map(withPrefix ? Variable::getName : Variable::getNameWithoutPrefix).collect(Collectors.toList());
    }

    @Override
    public List<String> getSelectAlias() {
        return variables.stream().map(Variable::getAlias).collect(Collectors.toList());
    }
    @Override
    public List<Table> getFrom() {
        List<Table> tables = new ArrayList<>();
        tables.add(source);
        return tables;
    }

    @Override
    public void execute(QueryExecutor queryExecutor) throws Exception {
        queryExecutor.execute(this.toString());
    }

    @Override
    public void setWhere(Object o) {

    }


    public Table getSource() {
        return source;
    }
    public Subquery setSource(Table source) { this.source = source;
    return this; }
    public List<Variable> getVariables() {
        return variables;
    }
    public Conditions getWhere() {
        return conditions;
    }
    @Override
    public void setWhere(Conditions conditions) {
        this.conditions = conditions;
    }
    public String getWhereExsits() { return whereExsits; }
    public void setWhereExsits(String whereExsits) { this.whereExsits = whereExsits; }
    public Float getTimeout() {
        return timeout;
    }
    public Integer getLimit() {
        return limit;
    }

    @Override
    public String toString() {
        String select = variables.stream().map(Variable::getNameWithoutPrefix).collect(Collectors.joining(", "));
        String from = getFrom().getFirst().getName();
        String where = getWhere() != null && !getWhere().toString().trim().isEmpty() ? " WHERE " + getWhere().toString() + " " : "";
        String limit = getLimit() != null ? " LIMIT " + getLimit().toString() : "";
        return String.format("SELECT %s FROM %s%s%s", select, from, where, limit);
    }
}
