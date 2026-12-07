CREATE OR REPLACE VIEW uax_datalake_db_dev.vw_gold_workday_positions_status AS
SELECT
    position_id,
    position_status,
    position_status_grouping,
    position_worker_type,
    job_profile,
    job_family,
    job_family_group,
    supervisory_organization_wid,
    cost_center_wid,
    default_compensation_grade,
    location,
    location_country,
    position_and_job_all_staffing_models,
    has_future_position_fill,
    coalesce(
        try(cast(substr(trim(future_position_fill_effective_date), 1, 10) AS date)),
        try(cast(date_parse(trim(future_position_fill_effective_date), '%m/%d/%Y') AS date))
    ) AS future_position_fill_effective_date,
    previous_incumbent,
    loaded_at,
    _data_as_of
FROM uax_datalake_db_dev.gold_workday_positions_status;
