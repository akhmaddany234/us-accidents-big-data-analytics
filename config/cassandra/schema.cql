CREATE KEYSPACE IF NOT EXISTS uas_accidents WITH replication = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE IF NOT EXISTS uas_accidents.ringkasan_per_menit (
  run_id text,
  state text,
  hari date,
  waktu_mulai timestamp,
  jumlah bigint,
  severity4 bigint,
  PRIMARY KEY ((run_id,state,hari),waktu_mulai)
) WITH CLUSTERING ORDER BY (waktu_mulai DESC);
