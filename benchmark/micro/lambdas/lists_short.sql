CREATE TABLE lists AS
SELECT ['aaaaaaaa', 'bbbbbbbb', 'cccccccc', 'dddddddd', 'eeeeeeee'] AS xs
FROM range(2000000) tbl(i);
