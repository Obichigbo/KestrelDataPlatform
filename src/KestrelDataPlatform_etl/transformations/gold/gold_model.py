from pyspark import pipelines as dp

catalog = spark.conf.get("source_catalog")
schema = spark.conf.get("source_schema")
timezone = "Europe/London"
source = f"{catalog}.{schema}"


# 1. Date dimension
@dp.materialized_view(name="dim_date", comment="UK local calendar dimension")
def dim_date():
    return spark.sql(f"""
        WITH dates AS (
            SELECT DATE(FROM_UTC_TIMESTAMP(scheduled_start_utc, '{timezone}')) AS dt
            FROM {source}.stg_sessions
            UNION ALL
            SELECT DATE(FROM_UTC_TIMESTAMP(started_at_utc, '{timezone}'))
            FROM {source}.stg_contacts
        ),
        calendar AS (
            SELECT EXPLODE(SEQUENCE(MIN(dt), MAX(dt), INTERVAL 1 DAY)) AS calendar_date
            FROM dates
        )
        SELECT
            CAST(DATE_FORMAT(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
            calendar_date,
            DAYOFWEEK(calendar_date) AS day_of_week,
            DATE_FORMAT(calendar_date, 'EEEE') AS day_name,
            MONTH(calendar_date) AS month_num,
            DATE_FORMAT(calendar_date, 'MMMM') AS month_name,
            QUARTER(calendar_date) AS quarter_num,
            YEAR(calendar_date) AS year_num,
            DAYOFWEEK(calendar_date) IN (1, 7) AS is_weekend
        FROM calendar
    """)


# 2. Learner dimension
@dp.materialized_view(name="dim_learner", comment="Pseudonymised SCD2 learner dimension")
def dim_learner():
    return spark.sql(f"""
        SELECT
            SHA2(CONCAT_WS('|', pseudo_learner_ref, CAST(valid_from AS STRING)), 256) AS learner_key,
            learner_id, pseudo_learner_ref, school_code,
            valid_from, valid_to, is_current
        FROM {source}.stg_learners
    """)


# 3. Session fact
@dp.materialized_view(name="fact_session", comment="Sessions with point-in-time learner relationships")
def fact_session():
    return spark.sql(f"""
        SELECT
            s.session_id, l.learner_key, l.pseudo_learner_ref,
            CAST(DATE_FORMAT(FROM_UTC_TIMESTAMP(s.scheduled_start_utc, '{timezone}'), 'yyyyMMdd') AS INT) AS session_date_key,
            DATE(FROM_UTC_TIMESTAMP(s.scheduled_start_utc, '{timezone}')) AS session_date_uk,
            s.tutor_id, s.programme, s.status, s.scheduled_start_utc,
            FROM_UTC_TIMESTAMP(s.scheduled_start_utc, '{timezone}') AS scheduled_start_uk
        FROM {source}.stg_sessions s
        LEFT JOIN dim_learner l
            ON s.learner_id = l.learner_id
            AND s.scheduled_start_utc >= l.valid_from
            AND (s.scheduled_start_utc < l.valid_to OR l.valid_to IS NULL)
    """)


# 4. Daily programme metrics
@dp.materialized_view(name="daily_programme_metrics", comment="Daily session counts and no-show rate")
def daily_programme_metrics():
    return spark.sql("""
        SELECT
            session_date_uk AS report_date_uk,
            programme,
            COUNT(*) AS total_sessions,
            COUNT_IF(status = 'booked') AS sessions_booked,
            COUNT_IF(status = 'attended') AS sessions_attended,
            COUNT_IF(status = 'no-show') AS sessions_no_show,
            COUNT_IF(status = 'cancelled') AS sessions_cancelled,
            ROUND(
                COUNT_IF(status = 'no-show')
                / NULLIF(COUNT_IF(status IN ('attended', 'no-show')), 0), 4
            ) AS no_show_rate
        FROM fact_session
        GROUP BY session_date_uk, programme
    """)


# 5. Daily queue metrics
@dp.materialized_view(name="daily_queue_metrics", comment="Daily inbound contacts, service level and AHT")
def daily_queue_metrics():
    return spark.sql(f"""
        WITH inbound AS (
            SELECT
                DATE(FROM_UTC_TIMESTAMP(started_at_utc, '{timezone}')) AS report_date_uk,
                queue,
                COUNT(*) AS inbound_contacts,
                COUNT_IF(answered) AS answered_contacts,
                COUNT_IF(answered AND within_sl_threshold) AS answered_within_sl,
                COUNT_IF(abandoned AND wait_time_s < 10) AS abandoned_under_10s,
                ROUND(AVG(CASE WHEN answered THEN handle_time_s END), 2) AS avg_handle_time_s
            FROM {source}.stg_contacts
            WHERE contact_type = 'inbound'
            GROUP BY
                DATE(FROM_UTC_TIMESTAMP(started_at_utc, '{timezone}')),
                queue
        )
        SELECT *,
            ROUND(
                answered_within_sl
                / NULLIF(inbound_contacts - abandoned_under_10s, 0), 4
            ) AS service_level
        FROM inbound
    """)
