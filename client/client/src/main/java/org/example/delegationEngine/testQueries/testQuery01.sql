SELECT p.book_id, p.title, p.genre, k.line
FROM  postgresql.pgdb.books_meta AS p,
      kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 1 OR p.book_id = 2 OR p.book_id = 3
ORDER BY p.book_id, k.linenumber
    LIMIT 10
