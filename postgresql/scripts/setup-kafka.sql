CREATE EXTENSION kafka_fdw;
CREATE SERVER kafka_server
FOREIGN DATA WRAPPER kafka_fdw
OPTIONS (
    brokers 'kafka:29092'
);
DROP FOREIGN TABLE IF EXISTS kafka_books;

CREATE FOREIGN TABLE kafka_books (
    id bigint,
    book_id bigint,
    author text,
    title text,
    line_number bigint,
    content text,
    ts timestamptz 
)
SERVER kafka_server
OPTIONS (
    topic 'book-stream-output-topic',
    format 'csv'
);

DROP TABLE IF EXISTS books_meta;
CREATE TABLE books_meta (
    book_id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    author TEXT NOT NULL,
    genre TEXT,
    published_year INT
);

-- Insert example metadata
INSERT INTO books_meta (book_id, title, author, genre, published_year) VALUES
(1, 'The Great Gatsby', 'F. Scott Fitzgerald', 'Fiction', 1925),
(2, 'Moby Dick', 'Herman Melville', 'Adventure', 1851),
(3, '1984', 'George Orwell', 'Dystopian', 1949);

--SELECT * FROM kafka_books LIMIT 10;
SELECT
    kb.author,
    kb.title,
    bm.genre,
    bm.published_year,
    kb.line_number,
    kb.content,
    kb.ts
FROM kafka_books kb
JOIN books_meta bm
    ON kb.book_id = bm.book_id
LIMIT 20;
SELECT
    now() as now,
    MIN(ts) AS min_t,
    MAX(ts) AS max_t,
    COUNT(*) AS n
FROM kafka_books
LIMIT 1;

