from pyspark.sql import SparkSession
import time 
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("MyApp").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

spark.conf.set("spark.sql.adaptive.enabled", "false")

# reading csv 
df = spark.read.format('csv').option("inferschema","true").option('header','true').load("/home/ubuntu/spark/data/BigMart Sales.csv")

# here we applying the partation technique to make the partation for the dataframe and than reduce the 
# and prenvent the reading all the file 

# we are uisng repartitioning
df = df.repartition(10)  # here make the paration for each stage is 10 beacusse we use the repartitioning 
#print() perpatition number that we have in the df 
print(df.rdd.getNumPartitions())

# writing this partition in the folder
df.write.format('parquet').mode('append').partitionBy('Outlet_Location_Type').save('/home/ubuntu/spark/data/output_data')

# reading the file for the folder where we store the data
df_par = spark.read.format('parquet').load('/home/ubuntu/spark/data/output_data').filter(col('Outlet_Location_Type')=="Tier 1")
df_par.show()

time.sleep(300)
spark.stop()