from pyspark.sql import SparkSession, functions as F
BASE='hdfs://namenode:8020/user/hadoop/tambahan'
spark=SparkSession.builder.appName('UAS-Spark-on-YARN').getOrCreate()
assert spark.sparkContext.master=='yarn',spark.sparkContext.master
print('YARN application ID:',spark.sparkContext.applicationId)
source=spark.read.parquet(BASE+'/clean/us_accidents_parquet')
result=source.groupBy('State').agg(F.count('*').alias('Total_Accidents'))
path=BASE+'/yarn/accidents_by_state'
result.write.mode('overwrite').parquet(path)
a=spark.read.parquet(path);b=spark.read.parquet(BASE+'/analisis_bisnis/pertanyaan_3/accidents_by_state')
assert a.exceptAll(b).count()==0 and b.exceptAll(a).count()==0,'Standalone and YARN aggregate mismatch'
print('YARN and standalone state counts match');a.orderBy(F.desc('Total_Accidents')).show(10);spark.stop()
