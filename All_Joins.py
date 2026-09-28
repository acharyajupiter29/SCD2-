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

data4 = [(1,"raj"),(2,"ravi"),(3,"sai"),(5,"rani")]
cust = spark.createDataFrame(data4,["id","name"])
cust.show()

data3 = [(1,"mouse"),(3,"mobile"),(7,"laptop")]
prod = spark.createDataFrame(data3,["id","product"])
prod.show()

print("=====inner join=====")
inner = cust.join(prod,["id"],"inner")
inner.show()

print("=====left join=====")
left = cust.join(prod,["id"],"left")
left.show()

print("=====right join=====")
right = cust.join(prod,["id"],"right")
right.show()

print("=====full join=====")
full = cust.join(prod,["id"],"full")
full.show()

print("====left anti join")
leftanti = cust.join(prod,["id"],"leftanti")
leftanti.show()

print("====cross_join====")
cross = cust.crossJoin(prod)
cross.show()