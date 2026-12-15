from pyspark.sql import SparkSession, functions as F
from pathlib import Path
import sys,json
BASE='hdfs://namenode:8020/user/hadoop/tambahan'
topic=sys.argv[1] if len(sys.argv)>1 else 'uas-accidents-v1'
spark=SparkSession.builder.appName('UAS-Verify-Cassandra').config('spark.cassandra.connection.host','cassandra').getOrCreate()
df=spark.read.format('org.apache.spark.sql.cassandra').options(keyspace='uas_accidents',table='ringkasan_per_menit').load().filter(F.col('run_id')==topic)
df.orderBy('hari','state','waktu_mulai').show(20,truncate=False)
summary=df.agg(F.count('*').alias('windows'),F.sum('jumlah').alias('total_events'),F.sum('severity4').alias('severity4')).first().asDict();summary['run_id']=topic
source=spark.read.json(BASE+'/stream/events_json')
expected=source.agg(F.count('*').alias('total_events'),F.sum(F.when(F.col('severity')==4,1).otherwise(0)).alias('severity4')).first().asDict()
summary['expected']=expected;summary['matches_expected']=summary['total_events']==expected['total_events'] and summary['severity4']==expected['severity4']
actual_state=df.groupBy('state').agg(F.sum('jumlah').alias('total_events'),F.sum('severity4').alias('severity4'))
expected_state=source.groupBy('state').agg(F.count('*').alias('total_events'),F.sum(F.when(F.col('severity')==4,1).otherwise(0)).alias('severity4'))
summary['state_totals_match']=actual_state.exceptAll(expected_state).count()==0 and expected_state.exceptAll(actual_state).count()==0
summary['matches_expected']=summary['matches_expected'] and summary['state_totals_match'] and expected['total_events']==100000
print(json.dumps(summary,indent=2))
out=Path('/home/spark/output/tambahan');out.mkdir(parents=True,exist_ok=True);(out/f'stream_{topic}.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
if summary['matches_expected']:
    df.write.mode('overwrite').parquet(BASE+'/stream/final/'+topic)
else:
    spark.stop();raise RuntimeError('Streaming counts do not match. Inspect offsets, progress, watermark and Cassandra before claiming completion.')
spark.stop()
