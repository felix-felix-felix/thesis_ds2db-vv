package org.example.sql;

import org.example.connection.QueryExecutor;

import java.util.List;

public interface Sql {
    List<Variable> getSelect();
    List<String> getSelectNames();
    List<String> getSelectAlias();
    List<Table> getFrom();
    Conditions getWhere();
    String toString();
    void execute(QueryExecutor queryExecutor) throws Exception;
}
