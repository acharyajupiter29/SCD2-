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


data = [
    ("00000000", "06-26-2011", 200, "Exercise", "GymnasticsPro", "cash"),
    ("00000001", "05-26-2011", 300, "Exercise", "Weightlifting", "credit"),
    ("00000002", "06-01-2011", 100, "Exercise", "GymnasticsPro", "cash"),
    ("00000003", "06-05-2011", 100, "Gymnastics", "Rings", "credit"),
    ("00000004", "12-17-2011", 300, "Team Sports", "Field", "paytm"),
    ("00000005", "02-14-2011", 200, "Gymnastics", None , "cash")
]

df = spark.createDataFrame(data).toDF("txnno","txndate","amount","category","subcategory","spendmode")
df.show()

seldf = df.select("txndate","txnno")
seldf.show()

dropdf = df.drop("txndate","amount")
dropdf.show()

print("===category = Exercise====")
sincol = df.filter("category = 'Exercise'")
sincol.show()


mulcol = df.filter("category = 'Exercise' and spendmode = 'cash'")
mulcol.show()

mulcolor = df.filter("category = 'Exercise' or spendmode = 'cash'")
mulcolor.show()

print("====Category in=====")
infil = df.filter("category in ('Gymnastics','Exercise')")
infil.show()

print("====Subcategory contains Gymnastics")
likefil = df.filter("subcategory like '%Gymnastics%'")
likefil.show()

print("====Subcategory is null")
nullfil = df.filter("subcategory is null")
nullfil.show()

print("=====Subcategory is not null")
notnullfil = df.filter("subcategory is not null")
notnullfil.show()

print("=====Category not equals to Exercise====")
notfil = df.filter("category != 'Exercise'")
notfil.show()