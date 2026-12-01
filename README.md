# incremental-load

## Cloud DWH (Supabase) connected to Power BI Service: medallion architecture, incremental batch loading, and live reporting.

### Demo
https://github.com/user-attachments/assets/ef11ca02-d24a-4502-a8ec-aa351bb8db29

### architecture

* Built a medallion architecture (`raw` → `stg` → `mart` Star Schema) in PostgreSQL on Supabase Cloud

### incremental_load

* Implemented a stored procedure to ingest data into the `mart` layer in controlled batches without full table reloads.

[Maven Analytics LEGO Sets](https://mavenanalytics.io/data-playground/lego-sets)
