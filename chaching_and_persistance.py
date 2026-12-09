from pyspark.sql import SparkSession
import time 
from pyspark.sql.functions import *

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

)

df_country = spark.createDataFrame(
    [
        ('US','united state'),
        ('IN','india'),
        ('UK','united kingdom')
    ],['code','country_name']
)
