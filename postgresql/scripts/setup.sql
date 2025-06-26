CREATE DATABASE bookdb;
\c bookdb
CREATE TABLE books_meta (
    book_id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    author TEXT NOT NULL,
    genre TEXT,
    published_year INT
);

-- Insert example metadata
INSERT INTO books_meta (title, author, genre, published_year) VALUES
('The Great Gatsby', 'F. Scott Fitzgerald', 'Fiction', 1925),
('Moby Dick', 'Herman Melville', 'Adventure', 1851),
('1984', 'George Orwell', 'Dystopian', 1949);
