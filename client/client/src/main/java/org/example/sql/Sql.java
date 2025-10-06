package org.example.sql;

import org.example.connection.Executors.QueryExecutor;

import java.util.List;

public interface Sql {
    List<Variable> getSelect();
    List<String> getSelectNames(boolean withPrefix);
    List<String> getSelectAlias();
    List<Table> getFrom();
    Conditions getWhere();

    void setWhere(Conditions conditions);

    String getWhereExsits();
    Float getTimeout();
    Integer getLimit();
    String toString();
    void execute(QueryExecutor queryExecutor) throws Exception;

    void setWhere(Object o);
}
