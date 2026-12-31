CREATE TABLE lic (a INT, b INT, s VARCHAR);
INSERT INTO lic VALUES (1, 2, 'x'), (3, 4, 'y'), (5, NULL, NULL);
SELECT a, b, invoke(lambda x: x + b, a), invoke(lambda x, y: x + y + a, a, b), invoke(lambda x: s || x::VARCHAR || s, a) FROM lic ORDER BY a;
