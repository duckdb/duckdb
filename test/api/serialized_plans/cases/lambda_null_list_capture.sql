CREATE TABLE lnl (i INT);
INSERT INTO lnl VALUES (1), (2);
SELECT i, list_transform(NULL, lambda x: x + i), list_filter(NULL, lambda x: x > i), list_transform([1, 2, 3], lambda x: x + i), list_transform([i, i + 1], lambda x: x * 2) FROM lnl ORDER BY i;
