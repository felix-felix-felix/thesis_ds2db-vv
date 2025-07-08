CREATE STREAM book_stream (
  tuple_id INTEGER,
  book_id INTEGER,
  author VARCHAR,
  title VARCHAR,
  linenumber INTEGER,
  line VARCHAR
) WITH (
  KAFKA_TOPIC='book-stream-output-topic',
  VALUE_FORMAT='DELIMITED'
);

CREATE TABLE books_meta (
  book_id INT PRIMARY KEY,
  title VARCHAR,
  author VARCHAR,
  genre VARCHAR,
  published_year INT
) WITH (
  KAFKA_TOPIC='jdbc-books_meta',
  VALUE_FORMAT='JSON'
);

CREATE STREAM enriched_book_stream AS
SELECT
  bs.book_id,
  bs.author,
  bs.title,
  bs.linenumber,
  bs.line,
  bm.genre,
  bm.published_year
FROM book_stream bs
LEFT JOIN books_meta bm
  ON bs.book_id = bm.book_id
EMIT CHANGES;
