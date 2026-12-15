from pyspark.sql import SparkSession, functions as F, types as T
import sys
BASE='hdfs://namenode:8020/user/hadoop/tambahan'
topic=sys.argv[1] if len(sys.argv)>1 else 'uas-accidents-v1'
spark=SparkSession.builder.appName('UAS-Kafka-Window-Cassandra').config('spark.cassandra.connection.host','cassandra').getOrCreate()
spark.sparkContext.setLogLevel('WARN')
schema=T.StructType([T.StructField('id',T.StringType()),T.StructField('state',T.StringType()),T.StructField('severity',T.IntegerType()),T.StructField('original_time',T.StringType())])
raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092').option('subscribe',topic).option('startingOffsets','earliest').option('maxOffsetsPerTrigger',20000).load())
# Window uses Kafka arrival time (historical replay), not 2016-2023 original accident time.
events=raw.select(F.from_json(F.col('value').cast('string'),schema).alias('e'),F.col('timestamp').alias('replay_time')).select('e.*','replay_time').filter(F.col('id').isNotNull() & F.col('state').isNotNull() & F.col('severity').between(1,4))
summary=(events.withWatermark('replay_time','2 minutes').groupBy(F.window('replay_time','1 minute'),'state').agg(F.count('*').alias('jumlah'),F.sum(F.when(F.col('severity')==4,1).otherwise(0)).alias('severity4')).select(F.lit(topic).alias('run_id'),'state',F.to_date('window.start').alias('hari'),F.col('window.start').alias('waktu_mulai'),'jumlah','severity4'))
def sink(batch,batch_id):
    # Each batch is an updated aggregate snapshot, not an incremental count.
    # Cassandra primary key makes replay of a committed batch idempotent.
    batch.persist()
    try:
        batch.write.format('org.apache.spark.sql.cassandra').mode('append').options(keyspace='uas_accidents',table='ringkasan_per_menit').save()
        batch.write.mode('overwrite').parquet(BASE+f'/stream/snapshots/{topic}/batch_{batch_id}')
        print('COMMITTED BATCH',batch_id,flush=True)
    finally: batch.unpersist()
q=(summary.writeStream.outputMode('update').foreachBatch(sink).option('checkpointLocation',BASE+'/stream/checkpoints/'+topic).trigger(processingTime='10 seconds').start())
print("STREAMING STARTED", topic, q.id, flush=True)
try:
    last_id = None
    while q.isActive:
        q.awaitTermination(10)
        progress = q.lastProgress
        if progress and progress.get('batchId') != last_id:
            last_id = progress.get('batchId')
            print('PROGRESS:', progress, flush=True)
finally:
    if q.isActive: q.stop()
    spark.stop()
