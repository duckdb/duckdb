CREATE TABLE lric (i INT, l INT[]);
INSERT INTO lric VALUES (1, [1, 2, 3]), (2, [4, 5]), (3, []), (4, NULL);
SELECT i, list_reduce(l, lambda acc, x: acc + x + i, i), list_reduce(l, lambda acc, x, idx: acc + x * idx + i, i * 10), list_reduce(l, lambda acc, x: acc || x::VARCHAR || i::VARCHAR, 'v') FROM lric ORDER BY i;
