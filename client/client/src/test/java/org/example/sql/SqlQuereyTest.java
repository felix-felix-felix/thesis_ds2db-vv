package org.example.sql;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;


public class SqlQuereyTest {

    @Test
    public void testSelectWithAliasAndFrom() {
        String sql = "SELECT a.id, a.amount AS amt FROM kafka.sales.orders AS a LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertEquals(sql, query.getSqlQuery());

        assertEquals(2, query.getSelect().size());
        assertEquals("a.id", query.getSelect().get(0).getName());
        assertNull(query.getSelect().get(0).getAlias());
        assertEquals("a.amount", query.getSelect().get(1).getName());
        assertEquals("amt", query.getSelect().get(1).getAlias());

        assertEquals(1, query.getFrom().size());
        assertEquals("kafka", query.getFrom().get(0).getSystem());
        assertEquals("sales", query.getFrom().get(0).getDb());
        assertEquals("orders", query.getFrom().get(0).getName());
        assertEquals("a", query.getFrom().get(0).getAlias());
    }

    @Test
    public void testSelectFromTwoSources() {
        String sql = "SELECT a.id, b.name FROM kafka.sales.orders AS a, postgres.pgdb.products AS b LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertEquals(2, query.getSelect().size());
        assertEquals("a.id", query.getSelect().get(0).getName());
        assertEquals("b.name", query.getSelect().get(1).getName());

        assertEquals(2, query.getFrom().size());
        assertEquals("kafka", query.getFrom().get(0).getSystem());
        assertEquals("postgres", query.getFrom().get(1).getSystem());
    }

    @Test
    public void testJoinParsing() {
        String sql = "SELECT a.id FROM kafka.sales.orders AS a JOIN postgres.pgdb.products AS b ON a.product_id = b.id LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertEquals(1, query.getSelect().size());
        assertEquals("a.id", query.getSelect().get(0).getName());

        assertEquals(1, query.getFrom().size());
        assertNotNull(query.getJoin());
        assertEquals("postgres", query.getJoin().getRightSource().getSystem());
        assertEquals("pgdb", query.getJoin().getRightSource().getDb());
        assertEquals("products", query.getJoin().getRightSource().getName());
        assertEquals("b", query.getJoin().getRightSource().getAlias());
        assertEquals("a.product_id", query.getJoin().getLeftVar().getName());
        assertEquals("b.id", query.getJoin().getRightVar().getName());
    }

    @Test
    public void testWhereWithLiteralsAndColumns() {
        String sql = "SELECT a.id FROM kafka.sales.orders AS a WHERE a.volume > 100 LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertNotNull(query.getWhere());
        assertEquals(1, query.getWhere().getConditions().size());
        assertEquals("a.volume", query.getWhere().getConditions().get(0).getLeftVar().getName());
        assertEquals("100", query.getWhere().getConditions().get(0).getRightVar().getName());
        assertEquals(">", query.getWhere().getConditions().get(0).getOperator());
    }

    @Test
    public void testWhereWithStringLiteral() {
        String sql = "SELECT b.name FROM postgres.pgdb.products AS b WHERE b.name != 'test' LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertEquals(1, query.getWhere().getConditions().size());
        assertEquals("b.name", query.getWhere().getConditions().get(0).getLeftVar().getName());
        assertEquals("'test'", query.getWhere().getConditions().get(0).getRightVar().getName());
    }

    @Test
    public void testGroupByClause() {
        String sql = "SELECT a.customer_id FROM kafka.sales.orders AS a GROUP BY a.customer_id LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertNotNull(query.getGroupBy());
        assertEquals(1, query.getGroupBy().size());
        System.out.println(query.getGroupBy().get(0));
        assertEquals("a.customer_id", query.getGroupBy().get(0).getName());
    }

    @Test
    public void testOrderByClause() {
        String sql = "SELECT a.id FROM kafka.sales.orders AS a ORDER BY a.id LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        assertNotNull(query.getOrderBy());
        assertEquals(1, query.getOrderBy().size());
        assertEquals("a.id", query.getOrderBy().get(0).getName());
    }

    @Test
    public void testFullQueryWithSelectFromWhere() {
        String sql = "SELECT a.id AS aid, b.name as bname " +
                "FROM kafka.sales.orders AS a, postgres.pgdb.products AS b " +
                "WHERE a.product_id = b.id AND a.volume > 30 AND b.name != 'name1' LIMIT 1";

        SqlQuerey query = new SqlQuerey(sql);
        assertEquals(sql, query.getSqlQuery());

        assertEquals(2, query.getSelect().size());
        assertEquals("a.id", query.getSelect().get(0).getName());
        assertEquals("aid", query.getSelect().get(0).getAlias());

        assertEquals("b.name", query.getSelect().get(1).getName());
        assertEquals("bname", query.getSelect().get(1).getAlias());

        assertEquals(2, query.getFrom().size());
        assertEquals("kafka", query.getFrom().get(0).getSystem());
        assertEquals("sales", query.getFrom().get(0).getDb());
        assertEquals("orders", query.getFrom().get(0).getName());
        assertEquals("a", query.getFrom().get(0).getAlias());

        assertEquals("postgres", query.getFrom().get(1).getSystem());
        assertEquals("pgdb", query.getFrom().get(1).getDb());
        assertEquals("products", query.getFrom().get(1).getName());
        assertEquals("b", query.getFrom().get(1).getAlias());

        assertNotNull(query.getWhere());
        assertEquals(3, query.getWhere().getConditions().size());

        assertEquals("a.volume", query.getWhere().getConditions().get(1).getLeftVar().getName());
        assertEquals("30", query.getWhere().getConditions().get(1).getRightVar().getName());
        assertEquals("'name1'", query.getWhere().getConditions().get(2).getRightVar().getName());
    }
    @Test
    public void testImplicitJoinConvertedToExplicitJoin() {
        String sql = "SELECT a.id, b.name FROM kafka.sales.orders AS a, postgres.pgdb.products AS b " +
                "WHERE a.product_id = b.id AND a.amount > 100 LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        // Validate that a JOIN was created from WHERE
        Join join = query.getJoin();
        assertNotNull(join);

        // Validate left and right variables in join
        assertEquals("a.product_id", join.getLeftVar().getName());
        assertEquals("b.id", join.getRightVar().getName());

        // Join should link correct tables
        assertEquals("a", join.getLeftSource().getAlias());
        assertEquals("b", join.getRightSource().getAlias());

        // WHERE clause must still include both conditions
        assertEquals(2, query.getWhere().getConditions().size());
        assertEquals("a.product_id", query.getWhere().getConditions().get(0).getLeftVar().getName());
        assertEquals("b.id", query.getWhere().getConditions().get(0).getRightVar().getName());
        assertEquals("a.amount", query.getWhere().getConditions().get(1).getLeftVar().getName());
    }

    @Test
    public void testNoJoinWhenSameSource() {
        String sql = "SELECT a.id FROM kafka.sales.orders AS a WHERE a.amount > 100 AND a.price < 50 LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        // No join should be created
        assertNull(query.getJoin());

        // Ensure both conditions are parsed
        assertEquals(2, query.getWhere().getConditions().size());
        assertEquals("a.amount", query.getWhere().getConditions().get(0).getLeftVar().getName());
        assertEquals("a.price", query.getWhere().getConditions().get(1).getLeftVar().getName());
    }


    @Test
    public void testJoinOnlyIfNotLiteral() {
        String sql = "SELECT a.id, b.name FROM kafka.sales.orders AS a, postgres.pgdb.products AS b " +
                "WHERE a.product_id = b.id AND b.name != 'abc' LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        // Join condition exists
        Join join = query.getJoin();
        assertNotNull(join);
        assertEquals("a.product_id", join.getLeftVar().getName());
        assertEquals("b.id", join.getRightVar().getName());

        // WHERE still includes both
        assertEquals(2, query.getWhere().getConditions().size());

        // Literal condition parsed correctly
        Variable literalVar = query.getWhere().getConditions().get(1).getRightVar();
        assertTrue(literalVar.isLiteral());
        assertEquals("'abc'", literalVar.getName());
    }
    @Test
    public void testJoinOnlyIfNotLiteralUppercase() {
        String sql = "SELECT a.id, b.name FROM kafka.sales.orders AS a, postgres.pgdb.products AS b " +
                "WHERE a.product_id = b.id AND b.name != 'ABC' LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        // Join condition exists
        Join join = query.getJoin();
        assertNotNull(join);
        assertEquals("a.product_id", join.getLeftVar().getName());
        assertEquals("b.id", join.getRightVar().getName());

        // WHERE still includes both
        assertEquals(2, query.getWhere().getConditions().size());

        // Literal condition parsed correctly
        Variable literalVar = query.getWhere().getConditions().get(1).getRightVar();
        assertTrue(literalVar.isLiteral());
        assertEquals("'ABC'", literalVar.getName());
    }

    @Test
    public void testInvalidJoinNotCreated() {
        String sql = "SELECT a.id, b.name FROM kafka.sales.orders AS a, postgres.pgdb.products AS b " +
                "WHERE a.product_id = 'abc' AND b.name = 'xyz' LIMIT 1";
        SqlQuerey query = new SqlQuerey(sql);

        // No join should be created since both sides are literals or scalar
        assertNull(query.getJoin());

        // Both WHERE conditions should exist
        assertEquals(2, query.getWhere().getConditions().size());
        assertTrue(query.getWhere().getConditions().get(0).getRightVar().isLiteral());
        assertTrue(query.getWhere().getConditions().get(1).getRightVar().isLiteral());
    }

}
