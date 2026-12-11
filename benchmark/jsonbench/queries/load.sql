create table bluesky(j VARIANT);
insert into bluesky from read_json_objects('https://blobs.duckdb.org/duckdb-data/jsonbench_file_0001.json.gz');
