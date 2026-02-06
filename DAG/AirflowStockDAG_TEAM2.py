
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime, timedelta

SNOWFLAKE_CONN_ID = "jan_airflow_snowflake"

default_args = {
    "owner": "team2",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="team2_project1_stock_dwh_v3",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["team2", "snowflake", "stock", "dwh"],
) as dag:

    # --- 1. SETUP: CREATE TABLES ---
    create_tables = SnowflakeOperator(
        task_id="create_tables_if_not_exists",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
        CREATE TABLE IF NOT EXISTS AIRFLOW0105.DEV.DIM_SYMBOL_2 (
            SYMBOL STRING, EXCHANGE STRING, NAME STRING, LOAD_TIME TIMESTAMP_NTZ
        );
        CREATE TABLE IF NOT EXISTS AIRFLOW0105.DEV.DIM_COMPANY_2 (
            COMPANY_ID STRING, COMPANY_NAME STRING, INDUSTRY STRING, SECTOR STRING, 
            CEO STRING, WEBSITE STRING, DESCRIPTION STRING
        );
        CREATE TABLE IF NOT EXISTS AIRFLOW0105.DEV.DIM_DATE_2 (
            DATE DATE, YEAR INT, QUARTER INT, MONTH INT, MONTH_NAME STRING, 
            DAY INT, DAY_OF_WEEK INT, WEEK_OF_YEAR INT, DATEKEY INT
        );
        CREATE TABLE IF NOT EXISTS AIRFLOW0105.DEV.FACT_STOCK_DAILY_2 (
            SYMBOL STRING, DATEKEY INT, COMPANY_ID STRING, OPEN FLOAT, HIGH FLOAT, 
            LOW FLOAT, CLOSE FLOAT, ADJCLOSE FLOAT, VOLUME BIGINT, PRICE FLOAT, 
            BETA FLOAT, VOLAVG FLOAT, MKTCAP FLOAT, LASTDIV FLOAT, RANGE STRING, 
            CHANGES FLOAT, DCFDIFF FLOAT, DCF FLOAT, LOAD_TIME TIMESTAMP_NTZ
        );
        """
    )

    # --- 2. DIMENSION MERGES (Logic as provided in original) ---
    merge_dim_symbol = SnowflakeOperator(
        task_id="merge_dim_symbol",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
        MERGE INTO AIRFLOW0105.DEV.DIM_SYMBOL_2 T
        USING (
          SELECT SYMBOL, EXCHANGE, NAME
          FROM US_STOCK_DAILY.DCCM.SYMBOLS
        ) S
        ON T.SYMBOL = S.SYMBOL
        WHEN MATCHED THEN UPDATE SET
          T.EXCHANGE = S.EXCHANGE,
          T.NAME = S.NAME,
          T.LOAD_TIME = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN
          INSERT (SYMBOL, EXCHANGE, NAME, LOAD_TIME)
          VALUES (S.SYMBOL, S.EXCHANGE, S.NAME, CURRENT_TIMESTAMP());
        """
    )

    merge_dim_company = SnowflakeOperator(
        task_id="merge_dim_company",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
        MERGE INTO AIRFLOW0105.DEV.DIM_COMPANY_2 T
        USING (
          SELECT
            ID AS COMPANY_ID,
            COMPANYNAME AS COMPANY_NAME,
            INDUSTRY,
            SECTOR,
            CEO,
            WEBSITE,
            DESCRIPTION
          FROM US_STOCK_DAILY.DCCM.COMPANY_PROFILE
        ) S
        ON T.COMPANY_ID = S.COMPANY_ID
        WHEN MATCHED THEN UPDATE SET
          T.COMPANY_NAME = S.COMPANY_NAME,
          T.INDUSTRY = S.INDUSTRY,
          T.SECTOR = S.SECTOR,
          T.CEO = S.CEO,
          T.WEBSITE = S.WEBSITE,
          T.DESCRIPTION = S.DESCRIPTION
        WHEN NOT MATCHED THEN
          INSERT (COMPANY_ID, COMPANY_NAME, INDUSTRY, SECTOR, CEO, WEBSITE, DESCRIPTION)
          VALUES (S.COMPANY_ID, S.COMPANY_NAME, S.INDUSTRY, S.SECTOR, S.CEO, S.WEBSITE, S.DESCRIPTION);
        """
    )

    merge_dim_date = SnowflakeOperator(
        task_id="merge_dim_date",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
        MERGE INTO AIRFLOW0105.DEV.DIM_DATE_2 T
        USING (
          SELECT DISTINCT
            DATE,
            YEAR(DATE) AS YEAR,
            QUARTER(DATE) AS QUARTER,
            MONTH(DATE) AS MONTH,
            TO_CHAR(DATE, 'MMMM') AS MONTH_NAME,
            DAY(DATE) AS DAY,
            DAYOFWEEK(DATE) AS DAY_OF_WEEK,
            WEEKOFYEAR(DATE) AS WEEK_OF_YEAR
          FROM US_STOCK_DAILY.DCCM.STOCK_HISTORY
        ) S
        ON T.DATE = S.DATE
        WHEN MATCHED THEN UPDATE SET
          T.YEAR = S.YEAR,
          T.QUARTER = S.QUARTER,
          T.MONTH = S.MONTH,
          T.MONTH_NAME = S.MONTH_NAME,
          T.DAY = S.DAY,
          T.DAY_OF_WEEK = S.DAY_OF_WEEK,
          T.WEEK_OF_YEAR = S.WEEK_OF_YEAR
        WHEN NOT MATCHED THEN
          INSERT (DATE, YEAR, QUARTER, MONTH, MONTH_NAME, DAY, DAY_OF_WEEK, WEEK_OF_YEAR)
          VALUES (S.DATE, S.YEAR, S.QUARTER, S.MONTH, S.MONTH_NAME, S.DAY, S.DAY_OF_WEEK, S.WEEK_OF_YEAR);
        """
    )

    # --- 3. FACT MERGE ---
    merge_fact_stock = SnowflakeOperator(
        task_id="merge_fact_stock_daily",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
        MERGE INTO AIRFLOW0105.DEV.FACT_STOCK_DAILY_2 F
        USING (
          WITH sh_dedup AS (
            SELECT
              sh.*,
              ROW_NUMBER() OVER (
                PARTITION BY sh.SYMBOL, sh.DATE
                ORDER BY sh.VOLUME DESC, sh.CLOSE DESC, sh.HIGH DESC
              ) AS rn
            FROM US_STOCK_DAILY.DCCM.STOCK_HISTORY sh
          )
          SELECT
            sh.SYMBOL,
            dd.DATEKEY,
            cp.ID AS COMPANY_ID,

            sh.OPEN, sh.HIGH, sh.LOW, sh.CLOSE, sh.ADJCLOSE, sh.VOLUME,
            cp.PRICE, cp.BETA, cp.VOLAVG, cp.MKTCAP,
            cp.LASTDIV, cp.RANGE, cp.CHANGES, cp.DCFDIFF, cp.DCF
          FROM sh_dedup sh
          JOIN AIRFLOW0105.DEV.DIM_DATE_2 dd
            ON dd.DATE = sh.DATE
          LEFT JOIN US_STOCK_DAILY.DCCM.COMPANY_PROFILE cp
            ON cp.SYMBOL = sh.SYMBOL
          WHERE sh.rn = 1
        ) S
        ON F.SYMBOL = S.SYMBOL
        AND F.DATEKEY = S.DATEKEY
        WHEN MATCHED THEN UPDATE SET
          F.COMPANY_ID = S.COMPANY_ID,
          F.OPEN = S.OPEN,
          F.HIGH = S.HIGH,
          F.LOW = S.LOW,
          F.CLOSE = S.CLOSE,
          F.ADJCLOSE = S.ADJCLOSE,
          F.VOLUME = S.VOLUME,
          F.PRICE = S.PRICE,
          F.BETA = S.BETA,
          F.VOLAVG = S.VOLAVG,
          F.MKTCAP = S.MKTCAP,
          F.LASTDIV = S.LASTDIV,
          F.RANGE = S.RANGE,
          F.CHANGES = S.CHANGES,
          F.DCFDIFF = S.DCFDIFF,
          F.DCF = S.DCF,
          F.LOAD_TIME = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN
          INSERT (
            SYMBOL, DATEKEY, COMPANY_ID,
            OPEN, HIGH, LOW, CLOSE, ADJCLOSE, VOLUME,
            PRICE, BETA, VOLAVG, MKTCAP,
            LASTDIV, RANGE, CHANGES, DCFDIFF, DCF,
            LOAD_TIME
          )
          VALUES (
            S.SYMBOL, S.DATEKEY, S.COMPANY_ID,
            S.OPEN, S.HIGH, S.LOW, S.CLOSE, S.ADJCLOSE, S.VOLUME,
            S.PRICE, S.BETA, S.VOLAVG, S.MKTCAP,
            S.LASTDIV, S.RANGE, S.CHANGES, S.DCFDIFF, S.DCF,
            CURRENT_TIMESTAMP()
          );
        """
    )

    quality_check_fact = SnowflakeOperator(
        task_id="quality_check_fact_table",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
        BEGIN
            -- Check 1: Ensure Fact Table is not empty
            LET row_count := (SELECT COUNT(*) FROM AIRFLOW0105.DEV.FACT_STOCK_DAILY_2);
            IF (row_count = 0) THEN
                RETURN 'FAIL: Fact table is empty';
            END IF;

            -- Check 2: Ensure no NULL keys in the Fact table (Referential Integrity)
            LET null_keys := (SELECT COUNT(*) FROM AIRFLOW0105.DEV.FACT_STOCK_DAILY_2 
                              WHERE SYMBOL IS NULL OR DATEKEY IS NULL);
            IF (null_keys > 0) THEN
                 -- We use a deliberate SQL error to fail the Airflow task
                SELECT 1/0; 
            END IF;

            RETURN 'SUCCESS: Data quality checks passed';
        END;
        """
    )

    # --- DEPENDENCY FLOW ---
    create_tables >> [merge_dim_symbol, merge_dim_company, merge_dim_date] >> merge_fact_stock >> quality_check_fact