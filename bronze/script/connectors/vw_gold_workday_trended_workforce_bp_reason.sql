CREATE OR REPLACE VIEW uax_datalake_db_dev.vw_gold_workday_trended_workforce_bp_reason AS
SELECT
    employee_id,
    position_id,
    business_process_reason_text,
    business_process_reason_category_text,
    business_process_type_text,
    record_type,
    coalesce(
        try(cast(substr(trim(record_date), 1, 10) AS date)),
        try(cast(date_parse(trim(record_date), '%m/%d/%Y') AS date))
    ) AS record_date,
    _inserted_at,
    _updated_at
FROM uax_datalake_db_dev.gold_workday_trended_workforce_bp_reason;
