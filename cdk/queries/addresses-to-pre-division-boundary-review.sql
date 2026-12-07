UNLOAD (
    WITH
        review AS (
            SELECT
                dc_stage,
                review_body_short_name,
                review_body_full_name,
                consultation_url,
                legislation_title,
                effective_date,
                organisation_name,
                organisation_official_name,
                organisation_gss,
                boundary_review_id,
                organisation_boundary_wkt
            FROM current_pre_division_boundary_reviews
            WHERE
                boundary_review_id = {boundary_review_id}
        ),
        results AS (
            SELECT
                a.uprn,
                a.address,
                a.postcode,
                a.addressbase_source,
                r.boundary_review_id,
                r.dc_stage,
                r.review_body_short_name,
                r.review_body_full_name,
                r.consultation_url,
                r.legislation_title,
                r.effective_date,
                r.organisation_name,
                r.organisation_official_name,
                r.organisation_gss
            FROM
                addressbase_partitioned a JOIN review r ON ST_WITHIN (
                    ST_POINT(a.longitude, a.latitude),
				ST_POLYGON(r.organisation_boundary_wkt)
			)
        )
    SELECT
        uprn,
        address,
        postcode,
        addressbase_source,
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
        boundary_review_id
    FROM results
) TO '$table_full_s3_path' WITH (
    format = 'PARQUET',
    compression = 'SNAPPY',
    partitioned_by = ARRAY['boundary_review_id']
)
