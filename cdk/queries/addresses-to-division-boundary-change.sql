UNLOAD (
    WITH
        divisionsets AS (
            SELECT
                division_slug,
                division_name,
                division_official_identifier,
                division_related_ballots,
                boundary_review_id,
                division_type,
                division_boundary_wkt,
                divisionset_pmtiles_url,
                divisionset_generation,
                dc_stage,
                review_body_short_name,
                review_body_full_name,
                consultation_url,
                legislation_title,
                effective_date,
                organisation_name,
                organisation_official_name,
                organisation_gss
            FROM current_division_boundary_changes
            WHERE
                boundary_review_id = {boundary_review_id}
                AND division_type = '{division_type}'
        ),
        old_divisionset AS (
            SELECT * FROM divisionsets WHERE divisionset_generation = 'old'
        ),
        new_divisionset AS (
            SELECT * FROM divisionsets WHERE divisionset_generation = 'new'
        ),
        addresses AS (
            SELECT
                a.uprn,
                a.address,
                a.postcode,
                a.addressbase_source,
                od.boundary_review_id,
                od.dc_stage,
                od.review_body_short_name,
                od.review_body_full_name,
                od.divisionset_pmtiles_url AS old_divisionset_pmtiles_url,
                nd.divisionset_pmtiles_url AS new_divisionset_pmtiles_url,
                od.division_type,
                od.division_slug AS old_division_slug,
                od.division_name AS old_division_name,
                od.division_official_identifier AS old_division_official_identifier,
                nd.division_slug AS new_division_slug,
                nd.division_name AS new_division_name,
                nd.division_official_identifier AS new_division_official_identifier,
                nd.division_related_ballots AS related_ballots,
                od.consultation_url,
                od.legislation_title,
                od.effective_date,
                od.organisation_name,
                od.organisation_official_name,
                od.organisation_gss
            FROM
                addressbase_partitioned a JOIN old_divisionset od ON ST_WITHIN (
                    ST_POINT(a.longitude, a.latitude),
				ST_POLYGON(od.division_boundary_wkt)
			) JOIN new_divisionset nd ON ST_WITHIN(
			    ST_POINT(a.longitude, a.latitude),
				ST_POLYGON(nd.division_boundary_wkt)
			)
        ),
        old_divisions AS (
            SELECT
                a.old_division_slug,
                COUNT(a.uprn),
                ARRAY_AGG(a.uprn ORDER BY a.uprn) as addresses_agg
            FROM
                addresses a
            GROUP BY a.old_division_slug
        ),
        new_divisions AS (
            SELECT
                a.new_division_slug,
                COUNT(a.uprn),
                ARRAY_AGG(a.uprn ORDER BY a.uprn) as addresses_agg
            FROM
                addresses a
            GROUP BY a.new_division_slug
        ),
        boundaries_the_same AS (
            SELECT
                od.old_division_slug, nd.new_division_slug
            FROM
                old_divisions od JOIN new_divisions nd ON od.addresses_agg = nd.addresses_agg
        ),
        names_the_same AS (
            SELECT
                od.old_division_slug, nd.new_division_slug
            FROM
                old_divisions od JOIN new_divisions nd ON od.old_division_slug = nd.new_division_slug
        ),
        results AS (
        	SELECT
        		a.uprn,
        		a.address,
        		a.postcode,
                a.addressbase_source,
                a.division_type,
        		a.boundary_review_id,
                a.dc_stage,
                a.review_body_short_name,
                a.review_body_full_name,
                a.old_divisionset_pmtiles_url AS old_divisionset_pmtiles_url,
                a.new_divisionset_pmtiles_url AS new_divisionset_pmtiles_url,
        		a.old_division_slug AS old_division_slug,
                a.old_division_name AS old_division_name,
        		a.old_division_official_identifier AS old_division_official_identifier,
        		a.new_division_slug AS new_division_slug,
                a.new_division_name AS new_division_name,
        		a.new_division_official_identifier AS new_division_official_identifier,
                a.consultation_url,
                a.legislation_title,
                a.effective_date,
                a.organisation_name,
                a.organisation_official_name,
                a.organisation_gss,
                a.related_ballots AS related_ballots,
                bts.old_division_slug IS NOT NULL AS boundary_same,
                nts.old_division_slug IS NOT NULL AS name_same
        FROM addresses a
        LEFT JOIN boundaries_the_same bts
            ON a.old_division_slug = bts.old_division_slug
            AND a.new_division_slug = bts.new_division_slug
        LEFT JOIN names_the_same nts
            ON a.old_division_slug = nts.old_division_slug
            AND a.new_division_slug = nts.new_division_slug
    )
    SELECT
        uprn,
        address,
        postcode,
        addressbase_source,
        CAST(
            ROW(
                division_type,
                old_division_slug,
                old_division_name,
                old_division_official_identifier,
                old_divisionset_pmtiles_url,
                new_division_slug,
                new_division_name,
                new_division_official_identifier,
                new_divisionset_pmtiles_url,
                CAST(json_parse(related_ballots) AS ARRAY(VARCHAR)),
                CASE
                    WHEN boundary_same AND name_same THEN 'NO_CHANGE'
                    WHEN boundary_same AND NOT name_same THEN 'NAME_CHANGED'
                    WHEN NOT boundary_same AND name_same THEN 'BOUNDARY_CHANGED'
                    ELSE 'BOTH_CHANGED'
                END
            ) AS ROW(
                division_type VARCHAR,
                old_division_slug VARCHAR,
                old_division_name VARCHAR,
                old_division_official_identifier VARCHAR,
                old_divisionset_pmtiles_url VARCHAR,
                new_division_slug VARCHAR,
                new_division_name VARCHAR,
                new_division_official_identifier VARCHAR,
                new_divisionset_pmtiles_url VARCHAR,
                related_ballots ARRAY(VARCHAR),
                change_scenario VARCHAR
            )
        ) AS boundary_change_details,
        MAP(
            ARRAY['dc_stage', 'review_body_short_name', 'review_body_full_name', 'consultation_url', 'legislation_title', 'effective_date', 'organisation_name', 'organisation_official_name', 'organisation_gss'],
            ARRAY[
                dc_stage,
                review_body_short_name,
                review_body_full_name,
                consultation_url,
                legislation_title,
                effective_date,
                organisation_name,
                organisation_official_name,
                organisation_gss
            ]
        ) AS boundary_review_details,
        boundary_review_id,
        division_type
    FROM results
) TO '$table_full_s3_path' WITH (
    format = 'PARQUET',
    compression = 'SNAPPY',
    partitioned_by = ARRAY['boundary_review_id', 'division_type']
)
