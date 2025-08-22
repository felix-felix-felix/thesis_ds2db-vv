SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20