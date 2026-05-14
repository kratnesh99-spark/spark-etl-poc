spark = SparkSession.builder.appName("ETLJob").getOrCreate()

df = spark.read.csv("file:///C:/Users/hp/spark-etl-poc/data/input.csv")
