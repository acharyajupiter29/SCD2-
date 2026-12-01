import os
import urllib.request
import ssl

data_dir = "data"
os.makedirs(data_dir, exist_ok=True)

data_dir1 = "hadoop/bin"
os.makedirs(data_dir1, exist_ok=True)

hadoop_home = os.path.abspath("hadoop")   # <-- absolute path
os.makedirs(os.path.join(hadoop_home, "bin"), exist_ok=True)

# ======================================================================================

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys
import os
import urllib.request
import ssl

python_path = sys.executable
os.environ['PYSPARK_PYTHON'] = python_path
os.environ['HADOOP_HOME'] = hadoop_home
os.environ['JAVA_HOME'] = r'C:\Users\Admin\.jdks\corretto-1.8.0_462'        #  <----- 🔴JAVA PATH🔴
######################🔴🔴🔴################################

#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 pyspark-shell'
#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-avro_2.12:3.5.4 pyspark-shell'
#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 pyspark-shell'


conf = (SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").
        set("spark.default.parallelism", "1"))
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)


##################🔴🔴🔴🔴🔴🔴 -> DONT TOUCH ABOVE CODE -- TYPE BELOW ####################################
from pyspark.sql.functions import *
from pyspark.sql.window import Window

import os
import urllib.request
import ssl
import subprocess
customer_dim_data = [(1,'manish','arwal','india','N','2022-09-15','2022-09-22'),
                     (2,'vikas','patna','india','Y','2023-08-12',None),
                     (3,'nikita','delhi','india','Y','2023-09-10',None),
                     (4,'rajesh','jaipur','india','Y','2023-06-10',None),
                     (5,'ayush','NY','USA','Y','2023-06-10',None),
                     (1,'manish','gurgram','india','Y','2022-09-25',None)]
customer_schema = ['id','name','city','country','active','eff_start_date','eff_end_date']
customer_dim_df = spark.createDataFrame(data = customer_dim_data,schema = customer_schema)
customer_dim_df.show()
sales_dim_data = [(1,1,'manish','2023-01-16','gurgram','india',380),
                  (77,1,'manish','2023-03-11','bangalore','india',300),
                  (12,3,'nikita','2023-09-20','delhi','india',350),
                  (54,4,'rajesh','2023-08-10','jaipur','india',340),
                  (65,5,'ayush','2023-09-07','moscow','russia',360),
                  (89,6,'rajat','2023-08-10','jaipur','india',400)]
sales_schema = ['sales_id','customer_id','customer_name','sales_date','food_delivery_add','food_delivery_country',
                'food_cost']
sales_dim_df = spark.createDataFrame(data = sales_dim_data,schema = sales_schema)
sales_dim_df.show()
c = customer_dim_df.alias("c")
s = sales_dim_df.alias("s")
joined_data = customer_dim_df.join(sales_dim_df,customer_dim_df["id"]==sales_dim_df["customer_id"],"left")
joined_data.show()
new_records_df = joined_data.where((s.food_delivery_add!= c.city) & (c.active == 'Y'))
new_records_df = joined_data.where((col("food_delivery_add")!= col("city")) & (col("active") == 'Y'))\
                                   .withColumn("active",lit("Y"))\
                                   .withColumn("effective_start_date",col("sales_date"))\
                                   .withColumn("effective_end_date",lit(None))\
                                        .select(
                                        "customer_id",
                                        "customer_name",
                                        col("food_delivery_add").alias("city"),
                                        "food_delivery_country",
                                        "active",
                                        "effective_start_date",
                                        "effective_end_date"
)
new_records_df.show()
new_records_df1 = new_records_df
new_records_df1.show()
#update the old records
#old_records
