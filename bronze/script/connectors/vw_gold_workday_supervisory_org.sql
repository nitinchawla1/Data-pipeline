CREATE OR REPLACE VIEW uax_datalake_db_dev.vw_gold_workday_supervisory_org AS
SELECT
    supervisory_organization_wid,
    -- paste remaining columns from SHOW COLUMNS IN uax_datalake_db_dev.gold_workday_supervisory_org;
    coalesce(
        try(cast(substr(trim(report_effective_date), 1, 10) AS date)),
        try(cast(date_parse(trim(report_effective_date), '%m/%d/%Y') AS date))
    ) AS report_effective_date,
    loaded_at,
    _data_as_of
FROM uax_datalake_db_dev.gold_workday_supervisory_org;
