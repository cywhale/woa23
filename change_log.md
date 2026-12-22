#### v0.0.1 first step to woa23 data download and zarr store
#### v0.0.2 Modify zarr store hierarchy to period_subgroup/param_subgroup
#### v0.0.3 Breaking incorporate 1-degree WOA23 data and validate ok
#### v0.0.4 Web API /api/woa23 first version and testing plot code/n1
#### v0.0.5 Use Dask client/major packages upgrade
#### v0.0.6 Fix empty parameter bug/major packages upgrade
#### v0.0.8 temporary version that complete Nutrients 1-degree/TS 0.25-degree conversion
#### v0.0.9 temporary version that complete Oxy 1-degree conversion
#### v0.1.0 Try to shared dask worker leak by unique naming scheme for Dask tasks/major package upgrade (numpy v2)
#### v0.1.1 Improve the PostGIS write-in by chunks using polars dataframe, greatly improve write-in speed

    -- small package upgrade
    -- add Research example: regional dissolved oxgen profile/n2
    -- add GSW-PY(gsw) to calculate potential density anomaly in example/n2

#### v0.1.2 improve Swagger doc (small package upgrade/stable since add research example)

    -- improve Research example (regional dissolved oxgen profile) code comments/n3
    -- add Comparison example: WOA23 vs GLODAP vs ODB CTD API of cruise OR1-287/n2
    -- Remark outlier of OR1-294 cruise cause abruptly smaller salinity in comparison example/n3

#### v0.1.3 Decouple shared Dask service and add reconnect-capable client

#### API 1.1.0 production deployment (2026-09-04; entry added 2026-12-22, no repo version assigned)

    -- "API 1.1.0" is the OpenAPI info.version; it is a separate series from the repo versions (v0.x.y) in this file
    -- remove the Dask client from the WOA23 API; production now runs dev2026/api (api.app:app) instead of woa23_app.py
    -- row order is part of the API contract since 1.1.0: time_period, depth, lat, lon, all ascending (JSON and CSV)
    -- the order of value columns is fixed by the code instead of depending on the process (spec 015)
    -- a valid CSV query that matches no data returns 200 with a header-only CSV instead of 400; JSON already returned 200 with []
    -- endpoint URLs and request parameters are unchanged
    -- source merged in PR #2 and records in PR #3, both on 2026-09-04
    -- no speed-up over the previous production version is claimed: no like-for-like production baseline exists
    -- see runs/d4/D4-post-cutover-observation.md and dev2026/specs/ROADMAP.md (status revision)

#### v0.2.0 WOA23 PostGIS / GeoServer performance milestone (2026-11-18)

    -- validate the N1 style method across representative WOA23 layers and four palette families
    -- add 49 additional N1 palette styles to seaimage's woa23 workspace (50 total, including the previously installed rainbow_256_n1)
    -- preserve existing defaults and client behavior
    -- record VM34 isolated rendering evidence and seaimage loopback/public-path comparisons
    -- document a reusable PostgreSQL/PostGIS + GeoServer performance investigation playbook
    -- no API contract or client code changed; N1 styles are opt-in by explicit style name
    -- see dev2026/specs/docs/geoserver-postgis-performance/README.md
