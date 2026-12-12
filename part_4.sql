--Part 4 queries:
------------------------------------------------------------------------------------------------------------------------------------------------------------------

--4.a.
WITH last_12 AS (
  SELECT (MAX(month_start) - INTERVAL '11 months')::date AS min_month
  FROM gold.dm_host_neighbourhood
),
lga_rev_12m AS (
  SELECT
    d.host_neighbourhood_lga AS lga_name,
    ROUND(AVG(d.avg_est_revenue_per_active_listing)::numeric, 2) AS avg_rev_12m
  FROM gold.dm_host_neighbourhood d
  JOIN last_12 w
    ON d.month_start >= w.min_month
  GROUP BY 1
),
ranked AS (
  SELECT
    lga_name,
    avg_rev_12m,
    RANK() OVER (ORDER BY avg_rev_12m DESC) AS r_desc,
    RANK() OVER (ORDER BY avg_rev_12m ASC)  AS r_asc
  FROM lga_rev_12m
),
top_bottom AS (
  SELECT lga_name, avg_rev_12m, 'TOP_3' AS bucket
  FROM ranked
  WHERE r_desc <= 3
  UNION ALL
  SELECT lga_name, avg_rev_12m, 'BOTTOM_3' AS bucket
  FROM ranked
  WHERE r_asc <= 3
)
SELECT
  tb.bucket,
  tb.lga_name,
  tb.avg_rev_12m,
  g02.median_age_persons,
  g02.median_mortgage_repay_monthly,
  g02.median_personal_income_weekly,
  g02.avg_household_size,
  g01.tot_population,
  g01.indigenous_p_tot_population,
  g01.australian_citizen_p,
  g01.comp_yr_12,
  g01.comp_yr_10
FROM top_bottom tb
LEFT JOIN gold.dim_lga dl
  ON dl.lga_name = tb.lga_name
LEFT JOIN gold.ref_census_g01 g01
  ON g01.lga_code_2016 = dl.lga_code_2016
LEFT JOIN gold.ref_census_g02 g02
  ON g02.lga_code_2016 = dl.lga_code_2016
ORDER BY
  CASE tb.bucket WHEN 'TOP_3' THEN 0 ELSE 1 END,
  tb.avg_rev_12m DESC;

------------------------------------------------------------------------------------------------------------------------------------------------------------------

--4.b.
WITH last_12 AS (
  SELECT (MAX(month_start) - INTERVAL '11 months')::date AS min_month
  FROM gold.dm_listing_neighbourhood
),
-- revenue per neighbourhood averaged over the latest 12 months
neigh_rev AS (
  SELECT
    d.listing_neighbourhood,
    AVG(d.avg_est_revenue_per_active_listing)::numeric(14,2) AS avg_rev_12m
  FROM gold.dm_listing_neighbourhood d
  JOIN last_12 w ON d.month_start >= w.min_month
  GROUP BY d.listing_neighbourhood
),
-- map neighbourhood to LGA code (gold bridge)
neigh_lga AS (
  SELECT
    nr.listing_neighbourhood,
    nr.avg_rev_12m,
    ds.lga_code_2016
  FROM neigh_rev nr
  LEFT JOIN gold.dim_suburb ds
    ON LOWER(TRIM(ds.suburb_name)) = LOWER(TRIM(nr.listing_neighbourhood))
),
-- attach median age from ref_census_g02
neigh_with_age AS (
  SELECT
    nl.listing_neighbourhood,
    nl.avg_rev_12m,
    g02.median_age_persons::double precision AS median_age
  FROM neigh_lga nl
  LEFT JOIN gold.ref_census_g02 g02
    ON g02.lga_code_2016 = nl.lga_code_2016
  WHERE nl.lga_code_2016 IS NOT NULL
    AND g02.median_age_persons IS NOT NULL
)
SELECT
  CORR(median_age, avg_rev_12m::double precision) AS pearson_r,
  COUNT(*) AS n_neighbourhoods
FROM neigh_with_age;

------------------------------------------------------------------------------------------------------------------------------------------------------------------

--4.c.
WITH last_12 AS (
  SELECT (MAX(month_start) - INTERVAL '11 months')::date AS min_month
  FROM gold.dm_listing_neighbourhood
),

-- Top 5 neighbourhoods by 12-month avg estimated revenue per active listing
top5_neighbourhoods AS (
  SELECT listing_neighbourhood
  FROM (
    SELECT
      d.listing_neighbourhood,
      AVG(d.avg_est_revenue_per_active_listing) AS avg_rev_12m,
      RANK() OVER (ORDER BY AVG(d.avg_est_revenue_per_active_listing) DESC) AS rnk
    FROM gold.dm_listing_neighbourhood d
    JOIN last_12 w ON d.month_start >= w.min_month
    GROUP BY d.listing_neighbourhood
  ) x
  WHERE rnk <= 5
),

-- Listing-month detail for those neighbourhoods in the last 12 months
detail AS (
  SELECT
    dl.listing_neighbourhood,
    dl.property_type,
    dl.room_type,
    dl.accommodates,
    f.month_start,
    -- stays only make sense for active listings
    GREATEST(0, 30 - COALESCE(f.availability_30, 0)) AS stays,
    (f.has_availability IS TRUE) AS is_active
  FROM gold.fact_listings_monthly f
  JOIN gold.dim_listing dl
    ON dl.listing_id = f.listing_id
  JOIN last_12 w
    ON f.month_start >= w.min_month
  JOIN top5_neighbourhoods t5
    ON t5.listing_neighbourhood = dl.listing_neighbourhood
),

-- Aggregate to neighbourhood × (property_type, room_type, accommodates)
by_type AS (
  SELECT
    listing_neighbourhood,
    property_type,
    room_type,
    accommodates,
    COUNT(*) FILTER (WHERE is_active)                       AS active_listing_months,
    SUM(stays) FILTER (WHERE is_active)                     AS total_stays_active,
    AVG(stays::numeric) FILTER (WHERE is_active)            AS avg_stays_active,
    COUNT(DISTINCT month_start)                              AS months_covered
  FROM detail
  GROUP BY listing_neighbourhood, property_type, room_type, accommodates
),

-- Pick the best type per neighbourhood by highest total stays (with tie-breakers)
ranked AS (
  SELECT
    b.*,
    ROW_NUMBER() OVER (
      PARTITION BY listing_neighbourhood
      ORDER BY total_stays_active DESC,
               avg_stays_active DESC,
               active_listing_months DESC
    ) AS rn
  FROM by_type b
)

SELECT
  listing_neighbourhood,
  property_type,
  room_type,
  accommodates,
  total_stays_active,
  avg_stays_active,
  active_listing_months,
  months_covered
FROM ranked
WHERE rn = 1
ORDER BY listing_neighbourhood;

------------------------------------------------------------------------------------------------------------------------------------------------------------------

--4.d.
WITH last_12 AS (
  SELECT (MAX(month_start) - INTERVAL '11 months')::date AS min_month
  FROM gold.fact_listings_monthly
),

-- listings seen in the last 12 months (host joins witj listing)
host_listings AS (
  SELECT DISTINCT f.host_id, f.listing_id
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
),

-- multi-listing hosts (more than 1 distinct listings in the last 12 months)
multi_hosts AS (
  SELECT host_id
  FROM host_listings
  GROUP BY host_id
  HAVING COUNT(DISTINCT listing_id) >= 2
),

-- map each host's listings to LGA code (via neighbourhood to (suburb to LGA))
host_lgas AS (
  SELECT DISTINCT
    hl.host_id,
    ds.lga_code_2016
  FROM host_listings hl
  JOIN multi_hosts mh          ON mh.host_id = hl.host_id
  JOIN gold.dim_listing dl     ON dl.listing_id = hl.listing_id
  LEFT JOIN gold.dim_suburb ds ON LOWER(TRIM(ds.suburb_name)) = LOWER(TRIM(dl.listing_neighbourhood))
  WHERE ds.lga_code_2016 IS NOT NULL
),

-- count distinct LGAs per host
per_host AS (
  SELECT host_id, COUNT(DISTINCT lga_code_2016) AS distinct_lgas
  FROM host_lgas
  GROUP BY host_id
)

-- 1) % of hosts in 1 LGA vs >=2 LGAs
SELECT
  SUM(CASE WHEN distinct_lgas = 1 THEN 1 ELSE 0 END)                    AS hosts_in_one_lga,
  SUM(CASE WHEN distinct_lgas >= 2 THEN 1 ELSE 0 END)                   AS hosts_in_multiple_lgas,
  COUNT(*)                                                               AS total_multi_listing_hosts,
  ROUND(100.0 * SUM(CASE WHEN distinct_lgas = 1 THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*),0), 2)                                        AS pct_in_one_lga,
  ROUND(100.0 * SUM(CASE WHEN distinct_lgas >= 2 THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*),0), 2)                                        AS pct_in_multiple_lgas
FROM per_host;

------------------------------------------------------------------------------------------------------------------------------------------------------------------

--4.e.
WITH last_12 AS (
  SELECT (MAX(month_start) - INTERVAL '11 months')::date AS min_month
  FROM gold.fact_listings_monthly
),

-- Hosts with exactly =1 distinct listing
single_hosts AS (
  SELECT host_id
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
  GROUP BY host_id
  HAVING COUNT(DISTINCT listing_id) = 1
),

-- Map each single-listing host to their sole listing_id
single_host_listing AS (
  SELECT host_id, MIN(listing_id) AS listing_id
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
  JOIN single_hosts sh USING (host_id)
  GROUP BY host_id
),

-- Compute per-host 12-month estimated revenue (for active months onlyy)
host_12m_revenue AS (
  SELECT
    f.host_id,
    SUM(
      CASE WHEN f.has_availability IS TRUE
           THEN GREATEST(0, 30 - COALESCE(f.availability_30, 0)) * f.price
           ELSE 0
      END
    )::numeric(14,2) AS revenue_12m
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
  JOIN single_host_listing shl
    ON shl.host_id = f.host_id
   AND shl.listing_id = f.listing_id
  GROUP BY f.host_id
),

-- Resolve each host to an LGA via their listing's neighbourhood
host_lga AS (
  SELECT
    shl.host_id,
    ds.lga_code_2016
  FROM single_host_listing shl
  JOIN gold.dim_listing dl
    ON dl.listing_id = shl.listing_id
  LEFT JOIN gold.dim_suburb ds
    ON LOWER(TRIM(ds.suburb_name)) = LOWER(TRIM(dl.listing_neighbourhood))
  WHERE ds.lga_code_2016 IS NOT NULL
),

-- Bring in annualised median mortgage per LGA (from census)
host_with_mortgage AS (
  SELECT
    h.host_id,
    h.revenue_12m,
    hl.lga_code_2016,
    (g02.median_mortgage_repay_monthly * 12)::numeric(14,2) AS mortgage_annual
  FROM host_12m_revenue h
  JOIN host_lga hl
    ON hl.host_id = h.host_id
  LEFT JOIN gold.ref_census_g02 g02
    ON g02.lga_code_2016 = hl.lga_code_2016
  WHERE g02.median_mortgage_repay_monthly IS NOT NULL
),

-- % of single-listing hosts whose revenue >= annualised mortgage, by LGA
per_lga AS (
  SELECT
    dl.lga_name,
    COUNT(*) AS hosts_count,
    SUM(CASE WHEN revenue_12m >= mortgage_annual THEN 1 ELSE 0 END) AS hosts_covering,
    ROUND(100.0 * SUM(CASE WHEN revenue_12m >= mortgage_annual THEN 1 ELSE 0 END)
          / NULLIF(COUNT(*), 0), 2) AS pct_hosts_cover_mortgage
  FROM host_with_mortgage hw
  LEFT JOIN gold.dim_lga dl
    ON dl.lga_code_2016 = hw.lga_code_2016
  GROUP BY dl.lga_name
)

SELECT
  lga_name,
  pct_hosts_cover_mortgage,
  hosts_covering,
  hosts_count
FROM per_lga
ORDER BY pct_hosts_cover_mortgage DESC, hosts_count DESC;

