CREATE TABLE olcomp (i INT, l INT[]);
INSERT INTO olcomp VALUES (1, [1, 2, 3, 4]), (2, [5, 6]), (3, [7]), (4, NULL);
SELECT i, [x + i FOR x IN l IF x % 2 = 0], [x * i FOR x IN l IF x > i] FROM olcomp ORDER BY i;
