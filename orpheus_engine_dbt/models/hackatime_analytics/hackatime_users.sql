{{ config(
    schema='hackatime_analytics',
    materialized='table'
) }}

-- One row per Hackatime account: id, Slack ID and sign-up time.
-- Dashboards read this instead of base_hackatime.users, whose other columns
-- (emails, tokens, addresses) stay out of reach of dashboard logins.
-- Keep it to these three columns.
SELECT
    u.id         AS hackatime_user_id,
    u.slack_uid,
    u.created_at
FROM {{ source('hackatime_raw', 'users') }} u
