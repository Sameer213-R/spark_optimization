from pyspark.sql import SparkSession
import time 
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("MyApp").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

spark.conf.set("spark.sql.adaptive.enabled", "false")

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

df_data = df_payment.join(broadcast(df_country),on='code',how='inner')
df_data.show()

time.sleep(300)
spark.stop()

# now is happning is here that is do the 200 paration for the both the DF and than do the 
# suffling and perform the sortmarage join to arrange the result and than proected 

# but for the smaller table is perform the suffling that we donot want so we are using the broadcast join 
# to aviode the partion and make the boradcast the small table to all the paration 

# so remamber all way that we write the broadcast to the front of the samller table in the size of join part to optimized the resources