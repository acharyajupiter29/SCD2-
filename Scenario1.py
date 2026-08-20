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


conf = SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)


##################🔴🔴🔴🔴🔴🔴 -> DONT TOUCH ABOVE CODE -- TYPE BELOW ####################################
from pyspark.sql.functions import *

from pyspark.sql.functions import *
from pyspark.sql.window import Window

from pyspark.sql.functions import *
import os
import urllib.request
import ssl
import subprocess

source = [(1,'A'),(2,'B'),(3,'C'),(4,'D')]
target = [(1,'A'),(2,'B'),(4,'X'),(5,'F')]
df1 = spark.createDataFrame(source,["id","name"])
df2 = spark.createDataFrame(target,["id","name1"])
df1.show()
df2.show()

print("====joindf====")
joindf = df1.join(df2,["id"],"full")
joindf.show()

print("====commdf====")
commdf = joindf.withColumn("comment",expr("case when name = name1 then 1 else 0 end"))
commdf.show()

print("====fildf====")
fildf = commdf.filter("comment=0")
fildf.show()

print("====finaldf=====")
finaldf = fildf.withColumn("comment",expr("""
            case 
            when name1 is null then 'new in source'
            when name is null then 'new in target'
            else 
            'mismatch'
            end
            """
            ))
finaldf.show()

print("====final output====")
finaldf = finaldf.drop("name","name1")
finaldf.show()