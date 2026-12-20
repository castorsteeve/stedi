/*
CREATE EXTERNAL TABLE `stedi.accelerometer_landing`(
  `user` string COMMENT 'from deserializer', 
  `timestamp` bigint COMMENT 'from deserializer', 
  `x` double COMMENT 'from deserializer', 
  `y` double COMMENT 'from deserializer', 
  `z` double COMMENT 'from deserializer')
ROW FORMAT SERDE 
  'org.openx.data.jsonserde.JsonSerDe' 
STORED AS INPUTFORMAT 
  'org.apache.hadoop.mapred.TextInputFormat' 
OUTPUTFORMAT 
  'org.apache.hadoop.hive.ql.io.IgnoreKeyTextOutputFormat'
LOCATION
  's3://steeve-stedi-lake-house/accelerometer/landing'
TBLPROPERTIES (
  'classification'='json', 
  'transient_lastDdlTime'='1797699325')

*/
CREATE EXTERNAL TABLE IF NOT EXISTS stedi.accelerometer_landing (
  `user` string,
  `timestamp` bigint,
  `x` double,
  `y` double,
  `z` double
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
STORED AS TEXTFILE
LOCATION 's3://steeve-stedi-lake-house/accelerometer/landing/'
TBLPROPERTIES ('classification' = 'json');