CREATE TABLE t (id INTEGER, v INTEGER, payload VARCHAR);
INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c');
UPDATE t SET v = v + 1 WHERE id >= 2 RETURNING *;
