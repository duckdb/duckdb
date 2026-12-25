CREATE TABLE lnc (i INT, j INT, l INT[]);
INSERT INTO lnc VALUES (10, 1, [1, 2, 3]), (20, 2, [4, 5]), (30, 3, NULL), (40, 4, []);
SELECT i, list_transform(l, lambda e: list_filter([e, e + 1, e + 2], lambda x: x > e + j - 1)), list_transform(l, lambda e, idx: list_reduce([e, idx], lambda acc, x: acc + x + e + i, j)), list_transform(l, lambda a: list_transform([a], lambda b: list_transform([b + j], lambda c: a + b + c + i))), list_filter(l, lambda e: len(list_filter(l, lambda x: x > e)) > j - 2) FROM lnc ORDER BY i;
