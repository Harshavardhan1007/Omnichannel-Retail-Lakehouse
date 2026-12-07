import os
import time

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def _force_utc():
    """Make Python AND the Spark JVM run in UTC, wherever this code runs.

    Postgres stores `timestamp without time zone` values (written in UTC by the
    container). Spark reads them as if they were in the JVM's local timezone.
    The Airflow container is UTC but the Mac is IST, so the same source row was
    stored 5h30m apart depending on where ingestion ran. Forcing UTC here makes
    the host and the container behave identically.

    TZ must be set before the JVM starts: the JVM inherits it from this process.
    time.tzset() makes Python itself (e.g. collect() of timestamps) use it too.
    """
    os.environ["TZ"] = "UTC"
    time.tzset()


def get_spark(app_name="ingestion"):
    _force_utc()
    region = os.environ["AWS_REGION"]
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
    )
    packages = [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        "org.postgresql:postgresql:42.7.3",
    ]
    spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
