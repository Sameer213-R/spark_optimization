from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MyApp").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
# desable AQe
spark.conf.set("spark.sql.adaptive.enabled", "false")

# reading the csv file
df = spark.read.format('csv').option('header', 'true').load('/home/ubuntu/spark/data/BigMart Sales.csv')
# this is commad that tell how many partitions are there in the dataframe
print(df.rdd.getNumPartitions())

# default number of partition is 128mb that we chnage to 128 kb than we see the number of partitions
spark.conf.set('spark.sql.files.maxPartitionBytes', 131072)  # 128 KB
df = spark.read.format('csv').option('header', 'true').load('/home/ubuntu/spark/data/BigMart Sales.csv')

print(df.rdd.getNumPartitions())



spark.stop()
