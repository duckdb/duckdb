CREATE TABLE olc (i INT, j INT, l INT[]);
INSERT INTO olc VALUES (1, 1, [1, 2, 3, 4]), (2, 2, [5, 6]), (3, 3, [7]), (4, 4, NULL), (5, 5, [0]);
SELECT i, list_transform(l, lambda x: x + i + j), list_filter(l, lambda x: x > i + 2), list_reduce(l, lambda acc, x: acc + x + i, j), list_transform(l, lambda e: list_transform([e, e + i], lambda x: x + e + j)), invoke(lambda x: x + j, i) FROM olc WHERE len(list_filter(l, lambda x: x > 0)) > 0 ORDER BY i;
