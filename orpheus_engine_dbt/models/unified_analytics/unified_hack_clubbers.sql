{{ config(
    schema='unified_analytics',
    alias='hack_clubbers',
    materialized='table',
    indexes=[
        {'columns': ['email']},
        {'columns': ['first_meaningful_event_at']},
    ]
) }}

{% set location_fuzz_salt = env_var('HACK_CLUBBERS_LOCATION_SALT') %}

WITH events_normalized AS (
    SELECT
        e.event_date,
        lower(btrim(e.email)) AS email,
        CASE
            WHEN POSITION('@' IN lower(btrim(e.email))) > 0 THEN
                split_part(split_part(lower(btrim(e.email)), '@', 1), '+', 1)
                || '@' ||
                split_part(lower(btrim(e.email)), '@', 2)
            ELSE split_part(lower(btrim(e.email)), '+', 1)
        END AS email_join_key,
        e.event,
        e.event_type,
        e.source_system
    FROM {{ ref('events') }} AS e
    WHERE NULLIF(btrim(e.email), '') IS NOT NULL
),

loops_profiles_raw AS (
    SELECT
        lower(btrim(a.email)) AS email,
        CASE
            WHEN POSITION('@' IN lower(btrim(a.email))) > 0 THEN
                split_part(split_part(lower(btrim(a.email)), '@', 1), '+', 1)
                || '@' ||
                split_part(lower(btrim(a.email)), '@', 2)
            ELSE split_part(lower(btrim(a.email)), '+', 1)
        END AS email_join_key,
        NULLIF(btrim(a.first_name), '') AS first_name,
        NULLIF(btrim(a.last_name), '') AS last_name,
        a.subscribed AS loops_subscribed,
        NULLIF(btrim(a.calculated_gender_best_known), '') AS gender_best_known,
        COALESCE(
            NULLIF(btrim(a.calculated_geocoded_country_name), ''),
            NULLIF(btrim(a.address_country), '')
        ) AS country,
        NULLIF(btrim(a.calculated_geocoded_country_code), '') AS country_code,
        a.calculated_geocoded_latitude AS latitude,
        a.calculated_geocoded_longitude AS longitude,
        a.user_group,
        a.updated_at
    FROM {{ source('loops', 'audience') }} AS a
    WHERE NULLIF(btrim(a.email), '') IS NOT NULL
),

-- Compute each user's raw first event in a single pass over events_normalized
-- instead of self-joining events_normalized against raw_first_events. The
-- self-join caused Postgres to misestimate join cardinality by >1000x, which
-- inflated the top-level plan cost into the billions and let the 1% fuzz
-- factor pick O(N*M) nested-loop joins on email_join_key.
events_with_raw_first AS (
    SELECT
        e.email,
        e.email_join_key,
        e.event_date,
        e.event,
        e.event_type,
        e.source_system,
        first_value(e.event_date) OVER w AS raw_first_event_at,
        first_value(e.event) OVER w AS raw_first_event,
        first_value(e.source_system) OVER w AS raw_first_source_system,
        row_number() OVER w AS raw_event_rn
    FROM events_normalized AS e
    WINDOW w AS (
        PARTITION BY e.email
        ORDER BY e.event_date ASC, e.source_system ASC, e.event_type ASC, e.event ASC
    )
),

first_event_candidates AS (
    SELECT
        e.email,
        e.email_join_key,
        e.raw_first_event_at,
        e.raw_first_event,
        CASE
            WHEN e.raw_first_source_system = 'hackClubAuth' THEN 'auth_30d_window'
            ELSE '24h_conflict_window'
        END AS attribution_window_label,
        e.event_date,
        e.event,
        e.event_type,
        e.source_system,
        COALESCE(
            event_override.source_system_priority,
            source_default.source_system_priority,
            100
        ) AS event_priority,
        COALESCE(
            event_override.first_meaningful_event_justification,
            source_default.first_meaningful_event_justification,
            'preferred_unprioritized_source_system'
        ) AS priority_justification
    FROM events_with_raw_first AS e
    LEFT JOIN {{ ref('event_priorities') }} AS event_override
      ON event_override.priority_scope = 'event_override'
     AND event_override.source_system = e.source_system
     AND event_override.event = e.event
    LEFT JOIN {{ ref('event_priorities') }} AS source_default
      ON source_default.priority_scope = 'source_system_default'
     AND source_default.source_system = e.source_system
     AND source_default.event IS NULL
    WHERE (
        e.event_date >= e.raw_first_event_at
        AND e.event_date < e.raw_first_event_at + CASE
            WHEN e.raw_first_source_system = 'hackClubAuth' THEN INTERVAL '30 days'
            ELSE INTERVAL '24 hours'
        END
    )
    OR (e.raw_first_event_at IS NULL AND e.raw_event_rn = 1)
),

first_meaningful_events AS (
    SELECT *
    FROM (
        SELECT
            c.*,
            row_number() OVER (
                PARTITION BY c.email
                ORDER BY
                    c.event_priority ASC,
                    c.event_date ASC,
                    c.source_system ASC,
                    c.event_type ASC,
                    c.event ASC
            ) AS rn
        FROM first_event_candidates AS c
    ) AS ranked
    WHERE rn = 1
),

first_meaningful_with_justification AS (
    SELECT
        f.email,
        f.email_join_key,
        CASE
            WHEN f.event_date IS NOT NULL THEN f.event
        END AS first_meaningful_event,
        f.event_date AS first_meaningful_event_at,
        CASE
            WHEN f.event_date IS NULL THEN NULL
            WHEN f.event = f.raw_first_event
              AND f.event_date = f.raw_first_event_at
                THEN 'raw_first_event'
            ELSE f.priority_justification || '_' || f.attribution_window_label
        END AS first_meaningful_event_justification
    FROM first_meaningful_events AS f
),

base_users AS (
    SELECT email, email_join_key
    FROM first_meaningful_with_justification

    UNION

    SELECT DISTINCT email, email_join_key
    FROM loops_profiles_raw
    WHERE user_group = 'Hack Clubber'
),

loops_profiles_ranked AS (
    SELECT
        email_join_key,
        first_name,
        last_name,
        bool_or(loops_subscribed) OVER (PARTITION BY email_join_key) AS loops_subscribed,
        gender_best_known,
        country,
        country_code,
        latitude,
        longitude,
        row_number() OVER (
            PARTITION BY email_join_key
            ORDER BY
                (user_group = 'Hack Clubber') DESC,
                updated_at DESC NULLS LAST,
                email ASC
        ) AS rn
    FROM loops_profiles_raw
),

loops_profiles AS (
    SELECT
        email_join_key,
        first_name,
        last_name,
        loops_subscribed,
        gender_best_known,
        country,
        country_code,
        latitude,
        longitude
    FROM loops_profiles_ranked
    WHERE rn = 1
),

approved_projects_normalized AS (
    SELECT
        CASE
            WHEN POSITION('@' IN lower(btrim(ap.email_trimmed_lowercased))) > 0 THEN
                split_part(split_part(lower(btrim(ap.email_trimmed_lowercased)), '@', 1), '+', 1)
                || '@' ||
                split_part(lower(btrim(ap.email_trimmed_lowercased)), '@', 2)
            ELSE split_part(lower(btrim(ap.email_trimmed_lowercased)), '+', 1)
        END AS email_join_key,
        ap.approved_at,
        ap.ysws_weighted_project_contribution,
        COALESCE(
            NULLIF(btrim(ap.geocoded_country), ''),
            NULLIF(btrim(ap.country), '')
        ) AS country,
        COALESCE(
            NULLIF(btrim(ap.geocoded_country_code), ''),
            CASE
                WHEN NULLIF(btrim(ap.country), '') ~ '^[A-Za-z]{2}$'
                    THEN upper(NULLIF(btrim(ap.country), ''))
            END
        ) AS country_code,
        ap.geocoded_latitude AS latitude,
        ap.geocoded_longitude AS longitude
    FROM {{ source('unified_ysws', 'approved_projects') }} AS ap
    WHERE NULLIF(btrim(ap.email_trimmed_lowercased), '') IS NOT NULL
),

approved_project_profiles_ranked AS (
    SELECT
        email_join_key,
        country,
        country_code,
        latitude,
        longitude,
        -- The project's own weight. ysws_weighted_project_contribution_per_author
        -- divides it among the YSWS staff authors credited with the project
        -- (ysws_authors), not among its builders, so it undercounts people.
        SUM(COALESCE(ysws_weighted_project_contribution, 0)) FILTER (WHERE approved_at IS NOT NULL) OVER (PARTITION BY email_join_key)::double precision AS weighted_projects_count,
        row_number() OVER (
            PARTITION BY email_join_key
            ORDER BY
                (
                    country IS NOT NULL
                    OR country_code IS NOT NULL
                    OR (latitude IS NOT NULL AND longitude IS NOT NULL)
                ) DESC,
                approved_at DESC NULLS LAST
        ) AS rn
    FROM approved_projects_normalized
),

approved_project_profiles AS (
    SELECT
        email_join_key,
        country,
        country_code,
        latitude,
        longitude,
        weighted_projects_count
    FROM approved_project_profiles_ranked
    WHERE rn = 1
),

users_enriched AS (
    SELECT
        lp.first_name,
        lp.last_name,
        u.email,
        lp.loops_subscribed,
        lp.gender_best_known,
        f.first_meaningful_event,
        f.first_meaningful_event_at,
        COALESCE(f.first_meaningful_event_justification, 'no_observed_event') AS first_meaningful_event_justification,
        COALESCE(lp.country, app.country) AS country,
        COALESCE(lp.country_code, app.country_code) AS country_code,
        COALESCE(lp.latitude, app.latitude) AS raw_latitude,
        COALESCE(lp.longitude, app.longitude) AS raw_longitude,
        COALESCE(app.weighted_projects_count, 0::double precision) AS weighted_projects_count
    FROM base_users AS u
    LEFT JOIN loops_profiles AS lp
      ON lp.email_join_key = u.email_join_key
    LEFT JOIN approved_project_profiles AS app
      ON app.email_join_key = u.email_join_key
    LEFT JOIN first_meaningful_with_justification AS f
      ON f.email = u.email
),

location_fuzz_inputs AS (
    SELECT
        *,
        (
            raw_latitude BETWEEN -90 AND 90
            AND raw_longitude BETWEEN -180 AND 180
        ) AS has_valid_coordinates,
        radians(raw_latitude) AS raw_latitude_radians,
        radians(raw_longitude) AS raw_longitude_radians,
        (
            (
                ('x' || substr(md5('{{ location_fuzz_salt }}' || ':' || email || ':bearing'), 1, 8))::bit(32)::bigint::double precision
                / 4294967295.0
            ) * 2 * pi()
        ) AS fuzz_bearing_radians,
        (
            sqrt(
                ('x' || substr(md5('{{ location_fuzz_salt }}' || ':' || email || ':distance'), 1, 8))::bit(32)::bigint::double precision
                / 4294967295.0
            )
            * (1.0 / 3958.7613)
        ) AS fuzz_distance_radians
    FROM users_enriched
),

location_fuzzed_latitude AS (
    SELECT
        *,
        CASE
            WHEN has_valid_coordinates THEN
                asin(
                    sin(raw_latitude_radians) * cos(fuzz_distance_radians)
                    + cos(raw_latitude_radians) * sin(fuzz_distance_radians) * cos(fuzz_bearing_radians)
                )
        END AS fuzzed_latitude_radians
    FROM location_fuzz_inputs
),

location_fuzzed AS (
    SELECT
        *,
        degrees(fuzzed_latitude_radians) AS fuzzed_latitude,
        CASE
            WHEN fuzzed_latitude_radians IS NOT NULL THEN
                mod(
                    (
                        degrees(
                            raw_longitude_radians
                            + atan2(
                                sin(fuzz_bearing_radians) * sin(fuzz_distance_radians) * cos(raw_latitude_radians),
                                cos(fuzz_distance_radians) - sin(raw_latitude_radians) * sin(fuzzed_latitude_radians)
                            )
                        ) + 540
                    )::numeric,
                    360
                )::double precision - 180
        END AS fuzzed_longitude
    FROM location_fuzzed_latitude
)

SELECT
    lp.first_name,
    lp.last_name,
    lp.email,
    lp.loops_subscribed,
    lp.gender_best_known,
    lp.first_meaningful_event,
    lp.first_meaningful_event_at,
    lp.first_meaningful_event_justification,
    lp.country,
    lp.country_code,
    lp.fuzzed_latitude,
    lp.fuzzed_longitude,
    lp.weighted_projects_count
FROM location_fuzzed AS lp
ORDER BY lp.email
