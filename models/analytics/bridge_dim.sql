{{
    config(
        materialized='table'
    )
}}

WITH extract_raw_data AS (
    SELECT 
        sub.id AS subjects_id, 
        sub.location AS location_json,
        json_extract_path_text(sub.location::json, 'Ward') AS ward_name,
        json_extract_path_text(sub.location::json, 'Block') AS block_name,
        json_extract_path_text(sub.location::json, 'District') AS district_name,
        json_extract_path_text(sub.location::json, 'Gram Panchayat') AS gp_name
    FROM {{ ref ('subjects_cdc') }} AS sub
),

user_map AS (
    -- choose the most recent username for each subject (by meeting_date)
    SELECT DISTINCT ON (subject_id)
        subject_id,
        username
    FROM {{ ref('dedup_enc') }}
    WHERE username IS NOT NULL
    ORDER BY subject_id, meeting_date DESC
),

transform_keys AS (
    SELECT 
        e.subjects_id,
        um.username,
        e.ward_name,
        e.block_name,
        e.district_name,
        e.gp_name
    FROM extract_raw_data e
    LEFT JOIN user_map um ON um.subject_id = e.subjects_id
)

SELECT
    cast( {{ dbt_utils.generate_surrogate_key(['subjects_id']) }} AS varchar) AS id,
    subjects_id,
    username,
    ward_name,
    block_name,
    district_name,
    gp_name
FROM transform_keys
