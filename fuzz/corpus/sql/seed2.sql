CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT, total MONEY(USD), note TEXT);
INSERT INTO orders VALUES (1, 7, 99.99, 'first'), (2, 7, 5.00, 'second');
