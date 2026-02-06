# Team 2 Airflow DAGs 
## Snowflake to Snowflake Dimensional Model (Team 2)

---

## Project Overview
This project focuses on reorganizing raw stock market data stored in Snowflake into a clean and easy-to-use dimensional data model. The source data already exists in Snowflake, and the objective is to transform it into dimension and fact tables without making any changes to the original source tables.

The entire workflow is managed using a single Airflow DAG, while Snowflake is used for both storage and SQL-based transformations. Incremental loading is implemented so that new data and updates from the source tables can be handled efficiently.

---

## Team Information
- Team: Team 2  
- Project: Airflow Team Project – Project 1  
- Technologies Used: Snowflake, Apache Airflow, SQL, GitHub  

---

## Source Tables
The following Snowflake tables are used as the source. These tables are treated as read-only and are not modified during the project.

- US_STOCK_DAILY.DCCM.COMPANY_PROFILE  
- US_STOCK_DAILY.DCCM.STOCK_HISTORY  
- US_STOCK_DAILY.DCCM.SYMBOLS  

---

## Target Schema
- Database: AIRFLOW0105  
- Schema: DEV  

### Dimension Tables
- DIM_SYMBOL_2 – Stores symbol and exchange information  
- DIM_COMPANY_2 – Stores company profile details such as industry, sector, CEO, and description  
- DIM_DATE_2 – Stores calendar-related attributes using a UUID-based primary key  

### Fact Table
- FACT_STOCK_DAILY_2 – Stores daily stock data  
- Grain: One record per symbol per date  

The target tables follow a star schema design for analytical use cases.

---

## ER Diagram
An ER diagram was created to represent the source tables, target dimension tables, fact table, and their relationships. As per project instructions, a single ER diagram is submitted for the entire team.

---

## Data Loading Strategy
The data loading process includes:
- Initial loading of all historical data  
- Incremental loads using MERGE statements  
- Updates to existing records when source data changes  
- Inserts for newly available data  

All SQL transformation logic is executed through Airflow.

---

## Airflow Design
- A single Airflow DAG handles the complete ETL flow  
- The DAG performs table creation, dimension loading, fact loading, and validation  
- Snowflake connection used in Airflow: jan_airflow_snowflake  

After the DAG file is pushed to the correct GitHub branch, it becomes available in the Airflow UI after a short synchronization period.

---

## Data Validation
Validation queries are run to ensure:
- No duplicate records exist in the fact table  
- All foreign keys correctly reference dimension tables  
- Target data aligns with source data in terms of record count and date coverage  

These checks help confirm data accuracy and integrity.

---

## Repository Structure
