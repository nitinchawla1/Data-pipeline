coalesce(
    to_date(trim(record_date), 'yyyy/MM/dd'),
    to_date(substring(trim(record_date), 1, 10), 'yyyy-MM-dd'),
    to_date(trim(record_date), 'M/d/yyyy')
) as record_date
