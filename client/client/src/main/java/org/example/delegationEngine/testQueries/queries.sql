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
SELECT l.l_orderkey, l.l_discount, o.o_totalprice
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE l.l_discount >= 5 AND l.l_extendedprice <= 5000
    LIMIT 300;

-- 12
SELECT o.o_orderstatus, l.l_quantity
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderstatus != 'F' AND l.l_quantity > 10
    LIMIT 200;

-- 13
SELECT l.l_partkey, l.l_extendedprice, o.o_orderdate
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE l.l_partkey >= 100 AND l.l_partkey <= 200
    LIMIT 400;

-- 14
SELECT o.o_orderkey, o.o_comment, l.l_tax
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderpriority = '2-HIGH' AND l.l_tax > 50
    LIMIT 150
TIMEOUT 45.0;

-- 15
SELECT l.l_quantity, o.o_totalprice
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE o.o_orderpriority = '2-HIGH' AND l.l_quantity != 0 AND l.l_extendedprice >= 1000
    LIMIT 500
TIMEOUT 45.0;

-- 16
SELECT o.o_orderdate, l.l_shipmode
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
    LIMIT 100;

-- 17
SELECT o.o_orderstatus, l.l_discount
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderstatus = 'P' AND l.l_discount < 10
    LIMIT 2500
TIMEOUT 15.0;

-- 18
SELECT l.l_orderkey, l.l_extendedprice, o.o_orderpriority
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
WHERE l.l_extendedprice >= 2000 AND o.o_orderpriority != '5-LOW'
    LIMIT 350;

-- 19
SELECT o.o_orderkey, l.l_linenumber, l.l_quantity
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE l.l_quantity <= 100 AND l.l_linenumber > 2
TIMEOUT 12.0;

-- 20
SELECT o.o_orderpriority, l.l_extendedprice, o.o_clerk
FROM kafka.orders_topic.orders AS o
         JOIN postgresql.pgdb.lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderpriority = '3-MEDIUM' AND l.l_extendedprice <= 10000
    LIMIT 300;
