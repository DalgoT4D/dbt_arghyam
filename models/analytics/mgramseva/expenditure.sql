-- 1. Configuration: The first line sets the configuration options for the subsequent code. 
--    It specifies that the resulting table should be materialized as a regular table in the 'intermediate_analytics_mgramseva' schema.

-- 2. Common Table Expressions (CTEs): CTEs are temporary result sets that can be referenced within the query. 
--    In this code, there is just one CTEs defined: `expense`.

--    - `expenditure`: This CTE (expense) aggregates the total expenditure for each tenant (tenantid) by date and month.

-- 3. Final Query: This query joins data from the "demand_collection" and expense tables based on tenant ID and date using a full outer join

-- In summary, From this query we get a table that has combined data from the tables "demand_collection" and "tenantexpenses", It shows data of the total amount spent 
--  by tenants on bills along with the month, year , total amount collected(total amount paid) and usernames associated with those tenantids.

-- Read about full outer join here ->>>>> https://www.tutorialspoint.com/sql/sql-full-joins.htm


{{ config(materialized='table') }}

WITH expense AS (
    SELECT
        tenantid,
        todate::date AS meeting_date,
        TO_CHAR(todate, 'Month') AS month_name,
        COALESCE(SUM(totalexpenditure), 0) AS total_expenditure  
    FROM 
        {{ ref('tenantexpenses') }} 
    GROUP BY 
        tenantid, 
        TO_CHAR(todate, 'Month'), 
        todate::date 
),

tenant_user_map AS (
    SELECT DISTINCT ON (tenantid)
        tenantid,
        username
    FROM {{ ref('transformed_tenantid') }}
    WHERE tenantid IS NOT NULL
    ORDER BY tenantid, username
),

final AS (
    SELECT 
        COALESCE(d.tenantid, e.tenantid) AS tenantid,  
        COALESCE(d.username, tum.username, 'Unknown') AS username,  
        COALESCE(e.total_expenditure, 0) AS total_expenditure,  
        COALESCE(DATE(d.meeting_date + interval '1 DAY'), e.meeting_date) AS meeting_date, 
        COALESCE(d.reporting_year, EXTRACT(YEAR FROM e.meeting_date)) AS reporting_year, 
        COALESCE(d.reporting_month, e.month_name) AS reporting_month,
        CASE
            WHEN COALESCE(d.reporting_month, e.month_name) = 'January  ' THEN '01 - January'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'February ' THEN '02 - February'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'March    ' THEN '03 - March'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'April    ' THEN '04 - April'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'May      ' THEN '05 - May'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'June     ' THEN '06 - June'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'July     ' THEN '07 - July'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'August   ' THEN '08 - August'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'September' THEN '09 - September'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'October  ' THEN '10 - October'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'November ' THEN '11 - November'
            WHEN COALESCE(d.reporting_month, e.month_name) = 'December ' THEN '12 - December'
            ELSE 'Unknown'
        END AS reporting_month_number,
        COALESCE(d.total_amount_paid, 0) AS total_amount_paid  
    FROM 
        {{ ref('demand_collection') }} AS d
    FULL OUTER JOIN 
        expense AS e
        ON 
            d.tenantid = e.tenantid
            AND DATE(d.meeting_date + interval '1 DAY') = e.meeting_date
    LEFT JOIN tenant_user_map AS tum
        ON COALESCE(d.tenantid, e.tenantid) = tum.tenantid
)

SELECT 
    f.tenantid,
    f.username,
    br.block_name,
    br.district_name,
    br.gp_name,
    br.ward_name,
    f.reporting_month_number AS "माह",
    f.reporting_year AS "वर्ष",
    f.meeting_date,
    f.meeting_date::date AS dalgo_date,
    MAX(f.total_expenditure) AS total_expenditure,
    SUM(f.total_amount_paid) AS total_amount_paid
FROM final AS f
LEFT JOIN {{ ref('bridge_dim') }} AS br
    ON f.username = br.username
GROUP BY 
    f.tenantid,
    f.username,
    br.block_name,
    br.district_name,
    br.gp_name,
    br.ward_name,
    f.reporting_month_number,
    f.reporting_year,
    f.meeting_date
