package org.example.sql;

import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class QueryParserTest {

    @Test
    public void testSimpleJoinQuery() throws Exception {
        String sql = """
            SELECT x.title, y.name 
            FROM x 
            JOIN y ON x.author_id = y.id
            WHERE y.country = 'US'
            """;

        QueryParser parser = new QueryParser(sql);
        String output = parser.getSubqueriesString();
        System.out.println(output);

        assertFalse(output.isEmpty());
        assertTrue(output.contains("--Source:X"));
        assertTrue(output.contains("SELECT AUTHOR_ID, TITLE FROM X;"));
        assertTrue(output.contains("--Source:Y"));
        assertTrue(output.contains("SELECT COUNTRY, ID, NAME FROM Y WHERE `Y`.`COUNTRY` = 'US';"));
        assertTrue(output.contains("`X`.`AUTHOR_ID` = `Y`.`ID`"));
    }
    @Test
    public void testTrippleJoinQuery() throws Exception {
        String sql ="""
               SELECT X.title, y.name, z.country
               FROM x 
               JOIN y ON x.author_id = y.id
               JOIN z ON y.country_id = z.country_id
               WHERE z.country = 'US' AND y.name = 'Berlin' OR x.name = 'abc'
               """;
        QueryParser parser = new QueryParser(sql);
        String output = parser.getSubqueriesString();

        System.out.println(output);
        assertFalse(output.isEmpty());
        assertTrue(output.contains("--Source:X"));
        assertTrue(output.contains("SELECT AUTHOR_ID, TITLE, NAME FROM X WHERE `X`.`NAME` = 'abc';"));
        assertTrue(output.contains("--Source:Y"));
        assertTrue(output.contains("SELECT COUNTRY_ID, ID, NAME FROM Y WHERE `Y`.`NAME` = 'Berlin';"));
        assertTrue(output.contains("--Source:Z"));
        assertTrue(output.contains("SELECT COUNTRY_ID, COUNTRY FROM Z WHERE `Z`.`COUNTRY` = 'US';"));
        assertTrue(output.contains("`Y`.`COUNTRY_ID` = `Z`.`COUNTRY_ID`, `X`.`AUTHOR_ID` = `Y`.`ID`"));
    }
    @Test
    public void testJoinWithoutJoinClauseQuery() throws Exception {
        String sql = """
                SELECT X.title, y.name
                FROM x, y
                where x.author_id = y.id
                """;
        QueryParser parser = new QueryParser(sql);
        String output = parser.getSubqueriesString();
        System.out.println(output);
        assertFalse(output.isEmpty());
        assertTrue(output.contains("--Source:X"));
        assertTrue(output.contains("SELECT AUTHOR_ID, TITLE FROM X"));
        assertTrue(output.contains("--Source:Y"));
        assertTrue(output.contains("SELECT ID, NAME FROM Y"));
    }

    @Test
    public void testSingleTable() throws Exception {
        String sql = "SELECT id, name FROM users WHERE age > 30";

        QueryParser parser = new QueryParser(sql);
        String output = parser.getSubqueriesString();
        System.out.println(output);
        assertFalse(output.isEmpty());
        assertTrue(output.contains("SELECT ID, NAME"));
        assertTrue(output.contains("FROM users"));
        assertTrue(output.contains("WHERE age > 30"));
    }

    @Test
    public void testNoWhereClause() throws Exception {
        String sql = "SELECT id FROM products";

        QueryParser parser = new QueryParser(sql);
        String output = parser.getSubqueriesString();

        System.out.println(output);
        assertFalse(output.isEmpty());
        assertTrue(output.contains("SELECT ID"));
        assertTrue(output.contains("FROM products"));
        assertFalse(output.toLowerCase().contains("where"));
    }

}
