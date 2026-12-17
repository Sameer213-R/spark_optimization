from pyspark.sql import SparkSession
import time 
from pyspark.sql.functions import *
from pyspark.storagelevel import StorageLevel  # this lib need to import to define the cache 
# memory and disk 

spark = SparkSession.builder.appName("MyApp").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

spark.conf.set("spark.sql.adaptive.enabled", "false")

# here we learn that how to chaching the datafrmae in the execture memory and disk 
# why we need beacuse if we del with the multiple dataframe like df1 ,df2, df3 and we 
# create the df4 with the help of the df1 or df2 than spark have to recalauclate the those df
# which take more resources  to agin calalcute those thing 
# for that  we use the chaching for that df to store the output data in memory or in the disk
# so when ever we need we can take from there and reuse for the df4 

df_payment = spark.createDataFrame(
    [
        (1,'US',100),
        (2,'IN',200),
        (3,'UK',300),
        (4,'US',400)
    ],['id','code','amount']

).cache()
# Other option are - 
# df.persist(StroageLevel.MEMORY_only) # MEMORY_ONLY AND DISK_ONLY
# to remove the cache use 
df.unpersist()

df_data_filter = df_payment.filter(col('code')=='US')

df_data_filter_id = df_payment.filter(
    (col("id") >= 3) & (col("code").isin(["US", "UK"]))
).show()

time.sleep(180)
spark.stop()

