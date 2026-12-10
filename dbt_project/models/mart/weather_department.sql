{{
    config(
        materialized='table',
        engine='MergeTree',
        partition_by='toYYYYMM(Date)',
        order_by='(Date, Code_departement)'
    )
}}

WITH weather_raw AS (
    SELECT *
    FROM {{ ref('archived_data') }}
),

weather_with_dominant_counts AS (
    SELECT
        *,
        countIf(conditions = conditions) OVER (
            PARTITION BY dates, weekday_name, department, conditions
        ) AS conditions_count,
        countIf(icon = icon) OVER (
            PARTITION BY dates, weekday_name, department, icon
        ) AS icon_count,
        countIf(descriptions = descriptions) OVER (
            PARTITION BY dates, weekday_name, department, descriptions
        ) AS descriptions_count
    FROM weather_raw
)

SELECT
    dates AS `Date`,
    weekday_name AS `Jour_semaine`,
    department AS `Departement`,

    if(count(temp) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(temp), 1))
        AS `Temperature_moyenne`,
    if(count(tempmax) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(tempmax), 1))
        AS `Temperature_maximale_moyenne`,
    if(count(tempmin) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(tempmin), 1))
        AS `Temperature_minimale_moyenne`,
    if(count(humidity) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(humidity), 1))
        AS `Humidite_moyenne`,
    if(count(windspeed) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(windspeed), 1))
        AS `Vent_moyen`,
    if(count(windgust) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(windgust), 1))
        AS `Rafale_moyenne`,
    if(count(pressure) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(pressure), 1))
        AS `Pression_moyenne`,
    if(count(precip) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(precip), 1))
        AS `Precipitations_moyennes`,
    if(count(precipprob) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(precipprob), 1))
        AS `Probabilite_pluie_moyenne`,
    if(count(solarradiation) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(solarradiation), 1))
        AS `Rayonnement_solaire_moyen`,
    if(count(uvindex) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(uvindex), 1))
        AS `Indice_UV_moyen`,
    if(count(cloudcover) = 0, CAST(NULL, 'Nullable(Float64)'), round(avg(cloudcover), 1))
        AS `Couverture_nuageuse_moyenne`,

    any(dep_code) AS `Code_departement`,
    any(reg_name) AS `Nom_region`,
    any(reg_code) AS `Code_region`,

    argMax(conditions, conditions_count) AS `Condition_dominante`,
    argMax(icon, icon_count) AS `Icone_dominante`,
    argMax(descriptions, descriptions_count) AS `Description_dominante`

FROM weather_with_dominant_counts
GROUP BY
    dates,
    weekday_name,
    department
