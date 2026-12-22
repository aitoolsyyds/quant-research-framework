-- Explicit status and units lookup; no fact scan.
SELECT namespace,name,status,footer_rows,scope FROM meta.tables ORDER BY namespace,name;
SELECT name,source_type,sql_type,status,unit FROM meta.columns
 WHERE namespace='cleaned' AND table_name='metrics';
-- Original strings, not cleaned facts. Native SQL connection should be read_only=True.
SELECT ticker,date,closeunadj FROM raw.stocks
 WHERE ticker='AAPL' AND date BETWEEN '2020-01-02' AND '2020-01-03' LIMIT 2;
-- Existing typed values; original ordinal is zero-based Parquet ordinal, not CSV physical line.
SELECT ticker,date,permaticker,closeunadj,source_row_id,
 assumed_available_at,verified_published_at FROM typed.stocks_mapped
 WHERE ticker='AAPL' AND date BETWEEN DATE '2020-01-02' AND DATE '2020-01-03' LIMIT 2;
-- Complete G1 physical facts: safe scalar metadata only; public time unknown.
SELECT ticker,date,parquet_physical_ordinal,native_key_state,available_at
 FROM cleaned.metrics LIMIT 3;
-- Exact ORIGINAL text, not normalized Decimal256. No automatic numeric conversion.
SELECT ticker,price,parquet_physical_ordinal FROM exact_source.metrics LIMIT 3;
-- Intentionally rejected: SELECT price FROM cleaned.metrics LIMIT 1;
-- Intentionally absent: cleaned.fundamentals (not COMPLETE in pinned generation).
