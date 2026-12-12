--Part 4 queries:
------------------------------------------------------------------------------------------------------------------------------------------------------------------

--4.a.
-- Rank property locations, independently of the host's residence.
WITH last_12 AS (
  SELECT (MAX(month_start) - INTERVAL '11 months')::date AS min_month
  FROM gold.fact_listings_monthly
),
property_month AS (
  SELECT dl.listing_lga_code AS lga_code_2016, f.month_start,
         AVG(f.estimated_nights * f.price) AS monthly_avg
  FROM gold.fact_listings_monthly f
  JOIN gold.dim_listing dl ON dl.listing_sk = f.listing_sk
  JOIN last_12 w ON f.month_start >= w.min_month
  WHERE dl.listing_lga_code IS NOT NULL AND f.has_availability IS TRUE
    AND f.price IS NOT NULL AND f.estimated_nights IS NOT NULL
  GROUP BY dl.listing_lga_code, f.month_start
),
lga_rev_12m AS (
  SELECT lga_code_2016, ROUND(AVG(monthly_avg)::numeric, 2) AS avg_rev_12m
  FROM property_month GROUP BY lga_code_2016
),
ranked AS (
  SELECT
    lga_code_2016,
    avg_rev_12m,
    RANK() OVER (ORDER BY avg_rev_12m DESC) AS r_desc,
    RANK() OVER (ORDER BY avg_rev_12m ASC)  AS r_asc
  FROM lga_rev_12m
),
top_bottom AS (
  SELECT lga_code_2016, avg_rev_12m, 'TOP_3' AS bucket
  FROM ranked
  WHERE r_desc <= 3
  UNION ALL
  SELECT lga_code_2016, avg_rev_12m, 'BOTTOM_3' AS bucket
  FROM ranked
  WHERE r_asc <= 3
)
SELECT
  tb.bucket,
  dl.lga_name AS property_lga,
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
  ON dl.lga_code_2016 = tb.lga_code_2016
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
neigh_lga AS (
  SELECT nr.*, geo.lga_code_2016
  FROM neigh_rev nr
  JOIN gold.geo_lookup geo ON geo.place = LOWER(TRIM(nr.listing_neighbourhood))
  WHERE nr.avg_rev_12m IS NOT NULL
),
-- attach median age from ref_census_g02
neigh_with_age AS (
  SELECT
    nl.listing_neighbourhood,
    nl.avg_rev_12m,
    MIN(g02.median_age_persons)::double precision AS median_age
  FROM neigh_lga nl
  LEFT JOIN gold.ref_census_g02 g02
    ON g02.lga_code_2016 = nl.lga_code_2016
  WHERE nl.lga_code_2016 IS NOT NULL
    AND g02.median_age_persons IS NOT NULL
  GROUP BY nl.listing_neighbourhood, nl.avg_rev_12m
  HAVING COUNT(DISTINCT g02.median_age_persons) = 1
)
SELECT
  CORR(median_age, avg_rev_12m::double precision) AS pearson_r,
  COUNT(DISTINCT listing_neighbourhood) AS n_neighbourhoods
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
      ROW_NUMBER() OVER (ORDER BY AVG(d.avg_est_revenue_per_active_listing) DESC NULLS LAST, d.listing_neighbourhood) AS rnk
    FROM gold.dm_listing_neighbourhood d
    JOIN last_12 w ON d.month_start >= w.min_month
    WHERE d.listing_neighbourhood IS NOT NULL
    GROUP BY d.listing_neighbourhood
    HAVING COUNT(d.avg_est_revenue_per_active_listing) > 0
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
    f.estimated_nights AS stays,
    (f.has_availability IS TRUE) AS is_active
  FROM gold.fact_listings_monthly f
  JOIN gold.dim_listing dl
    ON dl.listing_sk = f.listing_sk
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
  WHERE is_active AND stays IS NOT NULL
  GROUP BY listing_neighbourhood, property_type, room_type, accommodates
),

-- Pick the best type per neighbourhood by highest total stays (with tie-breakers)
ranked AS (
  SELECT
    b.*,
    ROW_NUMBER() OVER (
      PARTITION BY listing_neighbourhood
      ORDER BY total_stays_active DESC NULLS LAST,
               avg_stays_active DESC NULLS LAST,
               active_listing_months DESC, property_type, room_type, accommodates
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

-- Only classify portfolios with every observed location resolved.
per_host AS (
  SELECT f.host_id, COUNT(DISTINCT dl.listing_lga_code) AS distinct_lgas,
         COUNT(dl.listing_lga_code) AS mapped, COUNT(*) AS observations
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
  LEFT JOIN gold.dim_listing dl ON dl.listing_sk = f.listing_sk
  WHERE f.host_id IS NOT NULL
  GROUP BY f.host_id
  HAVING COUNT(DISTINCT f.listing_id) >= 2
)
SELECT
  COUNT(*) FILTER (WHERE mapped = observations AND distinct_lgas = 1) AS hosts_in_one_lga,
  COUNT(*) FILTER (WHERE mapped = observations AND distinct_lgas >= 2) AS hosts_in_multiple_lgas,
  COUNT(*) FILTER (WHERE mapped = observations) AS fully_mapped_hosts,
  ROUND(100.0 * COUNT(*) FILTER (WHERE mapped = observations AND distinct_lgas = 1)
        / NULLIF(COUNT(*) FILTER (WHERE mapped = observations), 0), 2) AS pct_in_one_lga,
  ROUND(100.0 * COUNT(*) FILTER (WHERE mapped = observations AND distinct_lgas >= 2)
        / NULLIF(COUNT(*) FILTER (WHERE mapped = observations), 0), 2) AS pct_in_multiple_lgas,
  COUNT(*) FILTER (WHERE mapped > 0 AND mapped < observations) AS partially_mapped_hosts,
  COUNT(*) FILTER (WHERE mapped = 0) AS unmapped_hosts,
  COUNT(*) AS total_multi_listing_hosts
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

-- Compute per-host 12-month estimated revenue (for active months only)
host_12m_revenue AS (
  SELECT
    f.host_id,
    SUM(
      CASE WHEN f.has_availability IS TRUE
           THEN f.estimated_nights * f.price
           ELSE 0
      END
    )::numeric(14,2) AS revenue_12m
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
  JOIN single_host_listing shl
    ON shl.host_id = f.host_id
   AND shl.listing_id = f.listing_id
  GROUP BY f.host_id
  HAVING COUNT(*) FILTER (WHERE f.has_availability IS TRUE
                          AND (f.price IS NULL OR f.estimated_nights IS NULL)) = 0
),

-- Require one consistent resolved property LGA across the full window.
host_lga AS (
  SELECT f.host_id, MIN(dl.listing_lga_code) AS lga_code_2016
  FROM gold.fact_listings_monthly f
  JOIN last_12 w ON f.month_start >= w.min_month
  JOIN single_host_listing shl USING (host_id, listing_id)
  LEFT JOIN gold.dim_listing dl ON dl.listing_sk = f.listing_sk
  GROUP BY f.host_id
  HAVING COUNT(dl.listing_lga_code) = COUNT(*)
     AND COUNT(DISTINCT dl.listing_lga_code) = 1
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

