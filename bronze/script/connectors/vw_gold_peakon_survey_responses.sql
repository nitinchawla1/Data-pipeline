CREATE OR REPLACE VIEW uax_datalake_db_dev.vw_gold_peakon_survey_responses AS
SELECT
    answer_id,
    question_id,
    question_text,
    category_id,
    category_name,
    question_group,
    answer_value,
    employee_id,
    employee_department,
    employee_location,
    try(cast(substr(trim(answered_at), 1, 10) AS date)) AS answered_at,
    _data_as_of
FROM uax_datalake_db_dev.gold_peakon_survey_responses;
