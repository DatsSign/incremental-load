# Cloud DWH & Incremental ELT Pipeline (PostgreSQL + Power BI)

**Stack:** PostgreSQL (`PL/pgSQL`) · Supabase Cloud · Power BI Service · ELT · Star Schema

End-to-end cloud data warehouse implementing a Medallion Architecture, incremental batch ingestion via stored procedures, and live BI reporting.

## Live Demo

https://github.com/user-attachments/assets/ef11ca02-d24a-4502-a8ec-aa351bb8db29

## Architecture (Medallion Pattern)

Built in PostgreSQL on **Supabase Cloud**, separating raw ingestion from analytics-ready models:

```text
public.lego_sets ──▶ raw.lego_sets ──▶ stg.lego_sets ──▶ mart (Star Schema) ──▶ Power BI Service
```

- **`raw` layer (`raw.lego_sets`):** Immutable landing zone ingesting incremental slices from the source (`public.lego_sets`).
- **`stg` layer (`stg.lego_sets`):** Text normalization (`TRIM`, `NULLIF`, `'Unknown'` fallbacks) and safe regex-validated type casting (`int4`, `numeric(10,2)`).
- **`mart` layer (Star Schema):** BI-ready dimensional model with surrogate keys:
  - **Fact:** `mart.fact_lego_sets`
  - **Dimensions:** `mart.dim_sets`, `mart.dim_themes`, `mart.dim_categories`

## Incremental Batch Loading (`mart.load_next_batch`)

Instead of full-table reloads, data moves through all layers in configurable batches (`p_batch_size`, default `2000`):

- **High-Watermarking:** Tracks `MAX(source_id)` and `MAX(row_id)` across layers to process only newly arrived records.
- **Idempotent Dimensions:** Populates dimensions using `ON CONFLICT DO NOTHING` before resolving surrogate keys (`set_key`, `theme_key`, `category_key`) into the fact table.
- **Live BI Integration:** Connected directly to **Power BI Service** so each batch execution updates reporting without rebuilding the model.

<details>
<summary><b>View Stored Procedure SQL (<code>mart.load_next_batch</code>)</b></summary>

```sql
create or replace procedure mart.load_next_batch(p_batch_size int default 2000)
language plpgsql
as $$
begin 
	
	--public as data source like api/crm/files etc.
	
	insert into raw.lego_sets 
	select *
	from public.lego_sets 
	where source_id > (select coalesce(max(source_id), 0) from raw.lego_sets)
	order by source_id
	limit p_batch_size;
	
	--raw -> stagging
	
	insert into stg.lego_sets (
		set_id, set_name, release_year, theme, subtheme, theme_group,
        category, pieces, minifigs, agerange_min, us_retailprice, row_id
	)
	select 
		coalesce(nullif(trim(set_id), ''), 'Unknown'),
		coalesce(nullif(trim(name), ''), 'Unknown'),
		year,
		coalesce(nullif(trim(theme), ''), 'Unknown'),
		coalesce(nullif(trim(subtheme), ''), 'Unknown'),
		coalesce(nullif(trim(theme_group), ''), 'Unknown'),
		coalesce(nullif(trim(category), ''), 'Unknown'),
		pieces,
		case when trim(minifigs) ~ '^\d+$' then trim(minifigs)::int4 end,
		case when trim(agerange_min) ~ '^\d+$' then trim(agerange_min)::int4 end,
		case when trim(us_retailprice) ~ '^\d+(\.\d+)?$' then trim(us_retailprice)::numeric(10,2) end,
		row_id
	from raw.lego_sets
	where row_id > (select coalesce(max(row_id), 0) from stg.lego_sets)
	order by row_id;
		
	-- stg -> mart
	
	insert into mart.dim_themes (theme_group, theme, subtheme)
	
	select distinct 
		coalesce(theme_group, 'Unknown'),
		coalesce(theme, 'Unknown'),
		coalesce(subtheme, 'Unknown')
	from stg.lego_sets
	where row_id > (select coalesce(max(row_id), 0) from mart.fact_lego_sets)
	on conflict (theme_group, theme, subtheme) do nothing;
	
	
	
	insert into mart.dim_categories (category)
	
	select distinct 
		coalesce(category, 'Unknown')
	from stg.lego_sets
	where row_id > (select coalesce(max(row_id), 0) from mart.fact_lego_sets)
	on conflict (category) do nothing;
		
	insert into mart.dim_sets (set_id, set_name)
	
	select distinct
		coalesce(set_id, 'Unknown'),
		set_name
	from stg.lego_sets
	where row_id > (select coalesce(max(row_id), 0) from mart.fact_lego_sets)
	on conflict (set_id) do nothing;
	
	
	insert into mart.fact_lego_sets 
	(row_id, set_key, theme_key, category_key,
    release_year, pieces, minifigs, agerange_min, us_retailprice)
	
	select 
    	ls.row_id,
    	ds.set_key,
    	dt.theme_key,
    	dc.category_key,
    	ls.release_year,
    	ls.pieces,
    	ls.minifigs,
    	ls.agerange_min,
    	ls.us_retailprice
    	from stg.lego_sets ls
    	join mart.dim_sets ds
    		on ds.set_id  = coalesce(ls.set_id, 'Unknown')
    	join mart.dim_themes dt
    		on dt.theme_group  = coalesce(ls.theme_group, 'Unknown')
    		and dt.theme = coalesce(ls.theme, 'Unknown')
    		and  dt.subtheme = coalesce(ls.subtheme, 'Unknown')
    	join mart.dim_categories dc
    		on dc.category = coalesce(ls.category, 'Unknown')
	where row_id > (select coalesce(max(row_id), 0) from mart.fact_lego_sets)
	order by ls.row_id;
    
end;
$$;

```
</details>

## Data Source
[Maven Analytics — LEGO Sets](https://mavenanalytics.io/data-playground/lego-sets)
