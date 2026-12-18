from pyspark.sql import SparkSession
import time 
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("MyApp").getOrCreate()

# desiabling the thing 
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set('spark.sql.optimizer.dynamicPartitionPruning','true')
spark.conf.set('spark.sql.autoBroadcastJoinThreshold',10485760)

# to make the dynamic partition pruning the there is one codition that is the partion column 
# is the same in the join column mean if we doing the partion based on the customer_id than the join condition is also based on the customer_id and same for the filter condition 

# condition to dynamice partition is 
#To get DPP to trigger, the partition column and the join column must be the exact same column:

# creating the student datafrma
df_student = spark.createDataFrame([(1,'John','Doe','1990-01-01','M',1),(2,'Jane','Doe','1995-05-05','F',1),(3,'Bob','Smith','1985-03-15','M',2),(4,'Alice','Johnson','1992-07-20','F',2),(5,'Charlie','Williams','1988-11-11','M',3),(6,'David','Brown','1998-09-09','M',3),(7,'Eve','Davis','1993-04-04','F',4),(8,'Frank','Miller','1997-02-28','M',4),(9,'Grace','Taylor','1999-06-16','F',5),(10,'Henry','Anderson','1994-08-12','M',5),(11,'Ivy','Thomas','1996-10-10','F',6),(12,'Jack','Jackson','1991-05-25','M',6)],['id','firstname','lastname','dob','gender','course_id'])

# creating course datafrmae
df_course = spark.createDataFrame([(1,'python'),
                                   (2,'ALML'),
                                   (3,'Data'),
                                   (4,'BI'),
                                   (5,'AI'),
                                   (6,'NLP')],['course_id','course'])

# write the in the data folder with partitionBy gender 
df_student.write.format("parquet").mode("overwrite").partitionBy("course_id").save("/home/ubuntu/spark/data/gender_data")

# creating the dataframe based on the pratition data 
df_pratation = spark.read.format("parquet").load("/home/ubuntu/spark/data/gender_data")

# as we deside we create a new df and jpin with the pratition data to see that how much file it scan 
df_new = df_course.join(df_pratation,on='course_id',how='inner')
df_new.filter(col('course') == 'AI').show()
time.sleep(240)
spark.stop()


# the regsion for the that the data frame course is not broadcast is 
# Why did Spark do this?
# When you create df_course using spark.createDataFrame(...), Spark turns it into an in-memory ExistingRDD and cannot calculate its byte size before running the query. Because Spark thinks df_pratation (8.6 KiB on disk) is smaller than an "unknown" size RDD, it broadcasts df_pratation first—meaning it has to read all 6 partitions before the join even happens!