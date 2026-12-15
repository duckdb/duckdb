CREATE TABLE lists AS
SELECT [repeat('a', 13 + (i + j) % 20) FOR j IN range(5)] AS xs
FROM range(2000000) tbl(i);
