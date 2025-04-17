--DROP SCHEMA public CASCADE;
--CREATE SCHEMA public;
CREATE DATABASE hivemetastore;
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
CREATE EXTENSION IF NOT EXISTS jdbc_fdw;

