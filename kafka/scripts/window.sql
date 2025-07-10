CREATE STREAM book_stream (
  tuple_id INTEGER KEY,
  book_id INTEGER,
  author VARCHAR,
  title VARCHAR,
  linenumber INTEGER,
  line VARCHAR
) WITH (
  KAFKA_TOPIC='book-stream-output-topic',
  VALUE_FORMAT='JSON'
);
PRINT 'book-stream-output-topic' FROM BEGINNING LIMIT 10;
-- what does work : 
CREATE TABLE avg_lin_num_per_min AS
SELECT
  book_id,
  WINDOWSTART AS window_start,
  WINDOWEND AS window_end,
  AVG(linenumber) AS avg_lin_num
FROM book_stream
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY book_id;
PRINT 'AVG_LIN_NUM_PER_MIN' FROM BEGINNING LIMIT 5;

CREATE TABLE avg_lin_num_hopping AS
SELECT
  book_id,
  WINDOWSTART AS window_start,
  WINDOWEND AS window_end,
  AVG(linenumber) AS avg_lin_num
FROM book_stream
WINDOW HOPPING (SIZE 5 MINUTES, ADVANCE BY 1 MINUTE)
GROUP BY book_id;
PRINT 'AVG_LIN_NUM_HOPPING' FROM BEGINNING LIMIT 5;

CREATE TABLE avg_lin_num_session AS
SELECT
  book_id,
  WINDOWSTART AS session_start,
  WINDOWEND AS session_end,
  AVG(linenumber) AS avg_lin_num
FROM book_stream
WINDOW SESSION (2 MINUTES)
GROUP BY book_id;
PRINT 'AVG_LIN_NUM_SESSION' FROM BEGINNING LIMIT 5;
-- however kafka requieres window to be combined with group with 
-- so these dont work
--CREATE TABLE lin_num_per_min AS
--SELECT
  --book_id,
  --WINDOWSTART AS window_start,
  --WINDOWEND AS window_end,
  --linnumber
--FROM sensor_data
--WINDOW TUMBLING (SIZE 1 MINUTE);
--
--CREATE TABLE lin_num_hopping AS
--SELECT
  --book_id,
  --WINDOWSTART AS window_start,
  --WINDOWEND AS window_end,
  --linenumber
--FROM book_stream
--WINDOW HOPPING (SIZE 5 MINUTES, ADVANCE BY 1 MINUTE);
--
--CREATE TABLE lin_num_session AS
--SELECT
  --book_id,
  --WINDOWSTART AS session_start,
  --WINDOWEND AS session_end,
  --linenumber
--FROM book_stream
--WINDOW SESSION (2 MINUTES);

-- but all these work, i think the alst one is what we need
CREATE TABLE batch_per_min
WITH (KEY_FORMAT='JSON') AS
SELECT
  book_id,
  linenumber,
  WINDOWSTART AS window_start,
  WINDOWEND AS window_end,
  COUNT(*) AS cnt
FROM book_stream
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY book_id, linenumber;
PRINT 'BATCH_PER_MIN' FROM BEGINNING LIMIT 5;

CREATE STREAM book_stream_with_batch_id AS
SELECT
  *,
  CAST(tuple_id / 100 AS INTEGER) AS batch_id
FROM book_stream;
PRINT 'BOOK_STREAM_WITH_BATCH_ID' FROM BEGINNING LIMIT 5;

CREATE TABLE batches_of_100 AS
SELECT
  batch_id,
  COLLECT_LIST(line) AS lines
FROM book_stream_with_batch_id
GROUP BY batch_id
EMIT CHANGES;
PRINT 'BATCHES_OF_100' FROM BEGINNING LIMIT 5;

