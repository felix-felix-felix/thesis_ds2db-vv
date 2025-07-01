CREATE EXTENSION kafka_fdw;
CREATE SERVER kafka_server
FOREIGN DATA WRAPPER kafka_fdw
OPTIONS (
    brokers 'kafka:29092'
);
CREATE FOREIGN TABLE kafka_books (
    book_id bigint,
    author text,
    title text,
    line_number bigint,
    content text
)
SERVER kafka_server
OPTIONS (
    topic 'book-stream-output-topic',
    format 'csv'
);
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
    kb.content
FROM kafka_books kb
JOIN books_meta bm
    ON kb.book_id = bm.book_id
LIMIT 20;

