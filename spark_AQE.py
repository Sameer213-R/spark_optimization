from pyspark.sql import SparkSession
import time 
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("MyApp").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# disable the aqe 
spark.conf.set("spark.sql.adaptive.enabled", "True")

# check that AQE is enable or not 
spark.conf.get("spark.sql.adaptive.enabled")

# learnig the AQE (adpative query execution)
# here we learn about the how AQE handel the 
# coalesce the partition / optimizing the join strategy 
# optimized the skewness 

# as we know that the spark create the 200 partation for the wide trnformation so, according 
# to stat of the query performace the AQE manage the partation

# as per join strategy the AQE identify the which join is usefull here like broadcat or sortmarage join 
# based ex-reming the query plan 

#the AQE hand the skewness by just divide the larage parttation into smaller part

df = spark.read.format('csv').option("inferschema","true").option('header','true').load("/home/ubuntu/spark/data/BigMart Sales.csv")

# see the partation 
print(df.rdd.getNumPartitions())

# apply the group by 
df_new=df.groupBy(col('Item_Fat_Content')).count()

df_new.show()
time.sleep(240)
spark.stop()



