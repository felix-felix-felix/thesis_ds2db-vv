-- 1
SELECT l.l_orderkey, l.l_quantity, o.o_totalprice
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
    LIMIT 500
TIMEOUT 50.0;

-- 2
SELECT o.o_orderstatus, l.l_partkey
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE l.l_extendedprice > 600
    TIMEOUT 50.0;

-- 3
SELECT l.l_orderkey, l.l_extendedprice, l.l_discount
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE l.l_discount > l.l_tax AND l.l_orderkey > 1000 AND l.l_orderkey < 1600
    LIMIT 250;

-- 4
SELECT o.o_orderkey, o.o_clerk, l.l_tax
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE l.l_shipdate = l.l_commitdate
    LIMIT 500;

-- 5
SELECT o.o_orderkey, l.l_partkey, l.l_quantity
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE l.l_quantity > 20
    LIMIT 1000;

-- 6
SELECT o.o_orderdate, l.l_suppkey
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderpriority = '1-URGENT' AND l.l_quantity < 50
    LIMIT 8;

-- 7
SELECT o.o_orderpriority, l.l_extendedprice
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
    WHERE l.l_shipmode = 'RAIL'
    TIMEOUT 50.0;

-- 8
SELECT l.l_orderkey, l.l_receiptdate, l.l_shipdate
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderpriority = '5-LOW' AND l.l_shipmode = 'AIR'
    LIMIT 200;

-- 9
SELECT o.o_comment, l.l_comment
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderstatus = 'O' AND o.o_orderpriority = '3-MEDIUM'
    LIMIT 50;

-- 10
SELECT o.o_orderkey, l.l_linenumber
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE l.l_quantity < 500 AND  o.o_orderpriority = '4-NOT SPECIFIED' AND l.l_shipmode = 'AIR'
    LIMIT 500;

-- 11
SELECT c.c_name, o.o_orderkey, o.o_totalprice
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
WHERE c.c_nationkey = 3 AND c.c_mktsegment = 'BUILDING'
    LIMIT 400;

-- 12
SELECT c.c_nationkey, o.o_totalprice
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
WHERE o.o_orderstatus = 'F'
    LIMIT 300;

-- 13
SELECT c.c_acctbal, o.o_orderkey
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
WHERE c.c_acctbal > 150
    LIMIT 500;

-- 14
SELECT c.c_name, o.o_orderpriority
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
WHERE o.o_orderpriority = '1-URGENT'
    LIMIT 250;

-- 15
SELECT c.c_mktsegment, o.o_totalprice
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
    TIMEOUT 40.0;

-- 16
SELECT c.c_name, o.o_orderdate
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
WHERE o.o_orderpriority = '5-LOW' AND c.c_nationkey = 2 OR c.c_nationkey = 3 OR c.c_nationkey = 4 OR c.c_nationkey = 5
    LIMIT 200;

-- 17
SELECT c.c_custkey, o.o_orderkey
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
    LIMIT 20;

-- 18
SELECT c.c_name, o.o_orderdate, o.o_totalprice
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
    WHERE c.custkey > 100 AND c.custkey < 130
    LIMIT 150;

-- 19
SELECT c.c_comment, o.o_comment
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
    LIMIT 3000;

-- 20
SELECT c.c_custkey, o.o_totalprice
FROM postgresql.pgdb.customer AS c
         JOIN kafka.orders_topic.orders AS o ON c.c_custkey = o.o_custkey
WHERE o.o_orderstatus = 'F' AND c.c_mktsegment = 'HOUSEHOLD'
    TIMEOUT 35.0;
