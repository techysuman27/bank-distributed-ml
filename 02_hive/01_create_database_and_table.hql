-- ===========================================================================
-- 1. DATA INGESTION AND TABLE CREATION
-- ===========================================================================
-- Hive = SQL on top of HDFS. Creating a table does NOT copy data into a
-- database engine. It writes a *schema* into the metastore and points it at
-- a folder in HDFS. The data stays plain CSV text files ("schema-on-read").

-- Q1. Create a Hive database named banking_data
CREATE DATABASE IF NOT EXISTS banking_data
COMMENT 'Bank marketing campaign data (capstone project)';

USE banking_data;

-- Q2. Define and create the table client_info with appropriate data types.
--     Note: `default` is a reserved word in HiveQL, so that column is
--     renamed to credit_default. All other names match bank.csv.
DROP TABLE IF EXISTS client_info;

CREATE TABLE client_info (
    age            INT     COMMENT 'Age of the client',
    job            STRING  COMMENT 'Type of job',
    marital        STRING  COMMENT 'Marital status',
    education      STRING  COMMENT 'Education level',
    credit_default STRING  COMMENT 'Has credit in default? (yes/no)',
    balance        INT     COMMENT 'Average yearly account balance (EUR)',
    housing        STRING  COMMENT 'Has housing loan? (yes/no)',
    loan           STRING  COMMENT 'Has personal loan? (yes/no)',
    contact        STRING  COMMENT 'Contact type: cellular/telephone/unknown',
    day            INT     COMMENT 'Last contact day of month',
    month          STRING  COMMENT 'Last contact month (jan..dec)',
    duration       INT     COMMENT 'Last contact duration in seconds',
    campaign       INT     COMMENT 'Contacts during this campaign',
    pdays          INT     COMMENT 'Days since previous campaign contact (-1 = never)',
    previous       INT     COMMENT 'Contacts before this campaign',
    poutcome       STRING  COMMENT 'Outcome of previous campaign',
    y              STRING  COMMENT 'TARGET: subscribed to a term deposit? (yes/no)'
)
COMMENT 'One row per client contacted in the campaign'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
-- skip.header.line.count = 1 -> ignore the CSV header row when reading
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Q3. Load the data from bank.csv into client_info.
--     LOAD DATA INPATH *moves* (not copies) the HDFS file into the table's
--     warehouse folder. That's why run_all.sh first copies the raw file to a
--     staging folder: the original in /data/bank/raw stays for MapReduce.
LOAD DATA INPATH '/data/bank/staging/bank.csv'
OVERWRITE INTO TABLE client_info;

-- Verify: schema, and where the data now physically lives in HDFS
DESCRIBE client_info;
DESCRIBE FORMATTED client_info;
