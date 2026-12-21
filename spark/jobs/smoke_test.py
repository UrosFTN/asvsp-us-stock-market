"""Smoke test for the Spark cluster.

Checks that the driver reaches the master, that an executor runs a tiny job,
and that Spark sees HDFS and the Hive metastore. No project data is read.
"""
from pyspark.sql import SparkSession


def main() -> None:
    spark = SparkSession.builder.appName("smoke-test").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Spark version: {spark.version}")
    print(f"Master: {spark.sparkContext.master}")

    # Runs on the executor: proves the worker accepts tasks.
    total = spark.range(1, 1001).groupBy().sum("id").collect()[0][0]
    print(f"Executor check, sum of 1..1000 = {total}")

    # Hive metastore check: lists the databases registered in the catalog.
    databases = [row[0] for row in spark.sql("SHOW DATABASES").collect()]
    print(f"Hive metastore databases: {databases}")

    # HDFS check: lists the top-level directories of the data lake.
    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    statuses = fs.listStatus(jvm.org.apache.hadoop.fs.Path("/"))
    print(f"HDFS root: {sorted(s.getPath().getName() for s in statuses)}")

    spark.stop()


if __name__ == "__main__":
    main()
