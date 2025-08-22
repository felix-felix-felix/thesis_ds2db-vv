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
    topic 'book_stream_output_topic',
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
(1, 'War and Peace', 'Leo Tolstoy', 'Historical Fiction', 1869),
(2, 'The Brothers Karamazov', 'Fyodor Dostoyevsky', 'Philosophical Fiction', 1880),
(3, 'The Idiot', 'Fyodor Dostoyevsky', 'Psychological Fiction', 1869),
(4, 'Crime and Punishment', 'Fyodor Dostoyevsky', 'Psychological Fiction', 1866),
(5, 'Ulysses', 'James Joyce', 'Modernist Fiction', 1922),
(6, 'Moby Dick', 'Herman Melville', 'Adventure Fiction', 1851),
(7, 'The History of the Peloponnesian War', 'Thucydides', 'Classical History', -411),
(8, 'The History of Herodotus — Volume 1', 'Herodotus', 'Classical History', -440),
(9, 'Los Cuatro Jinetes del Apocalipsis', 'Vicente Blasco Ibáñez', 'War Drama', 1916),
(10, 'Pride and Prejudice', 'Jane Austen', 'Romance', 1813),
(11, '1984', 'George Orwell', 'Dystopian Fiction', 1949),
(12, 'The Great Gatsby', 'F. Scott Fitzgerald', 'Modernist Fiction', 1925),
(13, 'The Catcher in the Rye', 'J.D. Salinger', 'Coming-of-Age Fiction', 1951),
(14, 'To Kill a Mockingbird', 'Harper Lee', 'Southern Gothic', 1960),
(15, 'The Odyssey', 'Homer', 'Epic Poetry', -700);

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

