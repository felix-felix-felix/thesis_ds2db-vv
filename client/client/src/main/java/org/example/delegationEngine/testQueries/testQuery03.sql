SELECT p.book_id, p.title, k.timestamp
FROM postgresql.pgdb.books_meta AS p
         JOIN kafka.book_stream_output_topic.stream AS k
              ON p.book_id = k.book_id
WHERE p.genre = 'Fiction'
ORDER BY k.timestamp
    LIMIT 5
