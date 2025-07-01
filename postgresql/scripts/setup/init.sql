--DROP SCHEMA public CASCADE;
--CREATE SCHEMA public;
--CREATE DATABASE hivemetastore;
\c pgdb;
DROP TABLE IF EXISTS objs;
CREATE TABLE objs (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50)
);
INSERT INTO objs (name) VALUES
('A'),
('B');

ALTER SYSTEM SET wal_level = logical;
ALTER TABLE public.objs REPLICA IDENTITY FULL;

-- In db/setup.sql
--CREATE EXTENSION IF NOT EXISTS jdbc_fdw;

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
(2, 'The Brothers Karamazov', 'Fyodor Dostoyevsky', 'Philosophical Novel', 1880),
(3, 'The Idiot', 'Fyodor Dostoyevsky', 'Psychological Novel', 1869),
(4, 'Crime and Punishment', 'Fyodor Dostoyevsky', 'Psychological Fiction', 1866),
(5, 'Ulysses', 'James Joyce', 'Modernist Novel', 1922),
(6, 'Moby Dick', 'Herman Melville', 'Adventure Fiction', 1851),
(7, 'The History of the Peloponnesian War', 'Thucydides', 'Historical Text', -411),
(8, 'The History of Herodotus — Volume 1', 'Herodotus', 'Historical Text', -440),
(9, 'Los Cuatro Jinetes del Apocalipsis', 'Vicente Blasco Ibáñez', 'War Novel', 1916),
(10, 'The Great Gatsby', 'F. Scott Fitzgerald', 'Fiction', 1925),
(11, '1984', 'George Orwell', 'Dystopian', 1949);

