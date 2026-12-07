CREATE OR REPLACE VIEW uax_datalake_db_dev.vw_gold_workday_positions_awaiting_approval AS
SELECT
    overall_business_process,
    supervisory_organization_wid,
    cost_center_wid,
    coalesce(
        try(cast(substr(trim(date_initiated), 1, 10) AS date)),
        try(cast(date_parse(trim(date_initiated), '%m/%d/%Y') AS date))
    ) AS date_initiated,
    business_process,
    job_profile,
    business_process_reason,
    business_process_reason_text,
    days_since_initiated,
    loaded_at,
    _data_as_of
FROM uax_datalake_db_dev.gold_workday_positions_awaiting_approval;
