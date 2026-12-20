import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node step_trainer_trusted
step_trainer_trusted_node1797734562289 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="step_trainer_trusted_node1797734562289")

# Script generated for node accelerometer_trusted
accelerometer_trusted_node1797734135253 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accelerometer_trusted_node1797734135253")

# Script generated for node SQL Query
SqlQuery4491 = '''
SELECT s.sensorReadingTime, s.serialNumber, s.distanceFromObject, a.x, a.y, a.z
FROM step_trainer_trusted s
INNER JOIN accelerometer_trusted a ON s.sensorReadingTime = a.timestamp
'''
SQLQuery_node1797734140258 = sparkSqlQuery(glueContext, query = SqlQuery4491, mapping = {"accelerometer_trusted":accelerometer_trusted_node1797734135253, "step_trainer_trusted":step_trainer_trusted_node1797734562289}, transformation_ctx = "SQLQuery_node1797734140258")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1797734140258, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1797727358726", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1797734143276 = glueContext.getSink(path="s3://steeve-stedi-lake-house/step_trainer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1797734143276")
AmazonS3_node1797734143276.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
AmazonS3_node1797734143276.setFormat("json")
AmazonS3_node1797734143276.writeFrame(SQLQuery_node1797734140258)
job.commit()