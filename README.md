Spotify End-to-End Azure Data Engineering Project

An end-to-end data pipeline on Azure that loads a Spotify-style dataset from Azure SQL Database into a lakehouse using the medallion architecture (bronze → silver → gold), with incremental loading, backfilling, schema evolution, and slowly changing dimensions (SCD Type 2).

Built while learning the Azure data engineering stack, following the tutorial linked in Acknowledgements. All code was typed, debugged and adapted by me in my own Azure subscription.

Architecture

Architecture diagram

Azure SQL Database
        │   (Azure Data Factory: parameterized, incremental, ForEach loop)
        ▼
ADLS Gen2 — bronze   (Parquet, one folder per table + one CDC watermark per table)
        │   (Databricks Auto Loader / Structured Streaming)
        ▼
ADLS Gen2 — silver   (Delta tables registered in Unity Catalog)
        │   (Lakeflow Declarative Pipelines / DLT, auto CDC flow)
        ▼
ADLS Gen2 — gold     (SCD Type 2 dimensions and fact table)
Tech stack
Azure Data Factory: orchestration and ingestion
Azure SQL Database: source system
Azure Data Lake Storage Gen2: bronze, silver and gold containers
Azure Databricks: Auto Loader, Structured Streaming, Delta Lake, Unity Catalog, Lakeflow Declarative Pipelines (DLT)
Python / PySpark, SQL, Jinja2
GitHub: version control (ADF is connected to Git)
What each layer does
Ingestion: Azure Data Factory
Incremental load with a watermark. Each table has its own cdc.json file that stores the last loaded value of its change column (updated_at, date or stream_timestamp). A Lookup reads it, the Copy activity loads only rows newer than that value, a Script activity gets the new MAX(...), and a second Copy writes it back.
Parameterized pipeline. schema, table, cdc_column and from_date are parameters, so one pipeline serves every table.
Backfilling. Setting from_date overrides the watermark and reloads data from any past date without changing the pipeline.
If Condition + Delete. If a run brings no new rows, the empty output file is deleted and the watermark is left untouched.
ForEach loop. An array (loop_input.json) with one entry per table runs the same logic for all five tables (DimUser, DimTrack, DimDate, DimArtist, FactStream).
Failure alerts. A Web activity called a Logic App to send an email on failure. (The Logic App was deleted afterward to avoid costs.)
Silver: Databricks Auto Loader
Reads the Parquet files from bronze with cloudFiles (Auto Loader), with schema evolution (addNewColumns) and exactly-once processing through checkpoints.
Applies light transformations (for example upper() on names and dropDuplicates), with reusable helpers in utils/.
Writes Delta tables registered in Unity Catalog (spotify_catalog.silver.*) using trigger(once=True).
Gold: Lakeflow Declarative Pipelines (DLT)
A staging table reads each silver table as a stream, and create_auto_cdc_flow builds the target with SCD Type 2 history (keys, sequence_by).
Gold tables: dimuser, dimtrack, dimdate, factstream.
A Jinja2-templated SQL query builds the fact-to-dimension joins from a list of parameters, so adding a table only means adding one dictionary.
Repository structure
├── README.md
├── architecture/          # diagram
├── adf/
│   ├── pipeline/          # incremental_ingestion.json, incremental_loop.json
│   ├── dataset/
│   ├── linkedService/
│   └── loop_input.json    # parameter array for the ForEach loop
├── databricks/
│   ├── silver_dims.py     # Auto Loader notebook
│   ├── jinja_notebook.py  # Jinja2 query builder
│   └── gold_pipeline/     # DLT transformations (SCD Type 2)
└── utils/
    └── Transformations.py # reusable helper functions
Challenges I solved
Lookup output shape: output.value[0] fails when "First row only" is on, because the output is firstRow. Fixed the setting and the expression.
Dynamic content bugs: a stray . and a missing @ in parameterized queries broke the SQL. Learned to read the final query in the activity's Input.
One CDC folder per table: the Lookup failed with PathNotFound until each table had its own <Table>_cdc folder.
Unity Catalog setup: the metastore could not find the Access Connector because I was signed in under the wrong directory (tenant). Fixed by using the tenant identity.
Metastore root credential error: the gold pipeline failed because the schema had no managed location. Recreating the schema with MANAGED LOCATION on its own container solved it.
Streaming checkpoints: mixing schema location and checkpoints across tables caused state mismatches. Rule: one checkpoint folder per table and per purpose.
Streaming vs batch DataFrames: writeStream failed because a transformation was applied to a batch DataFrame instead of the streaming one.
How to run (high level)
Create the Azure resources: SQL Database, Storage Account (bronze/silver/gold containers), Data Factory, Databricks workspace and Access Connector.
Load the source tables into Azure SQL with the script in sql/.
Create a <Table>_cdc folder in bronze for each table with cdc.json (initial value 1900-01-01) and empty.json.
Run the ADF incremental_loop pipeline.
Run the silver notebook, then the gold pipeline in Databricks.

Credentials, keys and endpoints are intentionally not included in this repository.

Acknowledgements

This project follows the tutorial Spotify End-to-End Azure Data Engineering Project. I adapted names, structure and fixes to my own environment.
