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

# creating the temper view for the country and payment
df_payment.createOrReplaceTempView('payment')
df_country.createOrReplaceTempView('country')

print('view are created')

# when you have perform the broadcast join top of the sql dataframe with help of sql hint
# when you start the query select *  /*broadcast(Table_name)*/ this how we need to pass the thing 
# than rest of the query  and the table is allway small table in the size that can fit in the executor memory
df_data = spark.sql("""
select /*broadcast(country)*/  *
from payment join 
country on payment.code = country.code
""")

# here we just advices to the spark that if need that use the broadcast join other it can otimized the
# the code by it own 
df_data.show()
time.sleep(180)
spark.stop()