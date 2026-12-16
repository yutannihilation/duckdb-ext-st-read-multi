LOAD spatial;

CREATE TABLE t_2048 AS
    SELECT point, random() as val
    FROM ST_GeneratePoints({min_x: 0, min_y:0, max_x:10, max_y:10}::BOX_2D, 2048, 42);
CREATE TABLE t_2049 AS
    SELECT point, random() as val
    FROM ST_GeneratePoints({min_x: 0, min_y:0, max_x:10, max_y:10}::BOX_2D, 2049, 42);

COPY t_2048 TO 'test/data/many_rows/points_2048.geojson' WITH (FORMAT GDAL, DRIVER 'GeoJSON');
COPY t_2048 TO 'test/data/many_rows/points_2048.gpkg' WITH (FORMAT GDAL, DRIVER 'GPKG');
COPY t_2048 TO 'test/data/many_rows/points_2048.shp' WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile');

COPY t_2049 TO 'test/data/many_rows/points_2049.geojson' WITH (FORMAT GDAL, DRIVER 'GeoJSON');
COPY t_2049 TO 'test/data/many_rows/points_2049.gpkg' WITH (FORMAT GDAL, DRIVER 'GPKG');
COPY t_2049 TO 'test/data/many_rows/points_2049.shp' WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile');

CREATE TABLE t_dates AS
    SELECT
        ST_Point(0, 0) as geom,
        'event1' as name,
        '2024-01-15'::DATE as event_date,
        '2024-01-15 10:30:00'::TIMESTAMP as event_datetime
    UNION ALL SELECT
        ST_Point(1, 1),
        'event2',
        '2024-06-30'::DATE,
        '2024-06-30 23:59:59.999'::TIMESTAMP
    UNION ALL SELECT
        ST_Point(2, 2),
        'event3',
        NULL,
        NULL;

COPY t_dates TO 'test/data/dates.gpkg' WITH (FORMAT GDAL, DRIVER 'GPKG');

-- Shapefiles to test the column order and the schema validation.
-- The directories under test/data/shapefile_column_order/ must exist.
CREATE TABLE t_order_single AS
    SELECT * FROM (VALUES
        (ST_Point(1, 2), 1.0, 'sp-1', 'b-1', 'k-1', 10.5),
        (ST_Point(3, 4), 2.0, 'sp-2', 'b-2', 'k-2', 20.5)
    ) t(geom, fid, "SP_ID", "建物ID", "KeyCode", "AreaSerach");
CREATE TABLE t_order_a AS
    SELECT ST_Point(1, 2) AS geom, 1.0 AS fid, 'sp-a' AS "SP_ID", 'name-a' AS name;
CREATE TABLE t_order_b AS
    SELECT ST_Point(3, 4) AS geom, 2.0 AS fid, 'sp-b' AS "SP_ID", 'name-b' AS name;

-- fields are not in name order
COPY t_order_single TO 'test/data/shapefile_column_order/single/points.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');

-- same fields in a different order
COPY t_order_a TO 'test/data/shapefile_column_order/reordered/a.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (SELECT geom, name, fid, "SP_ID" FROM t_order_b) TO 'test/data/shapefile_column_order/reordered/b.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');

-- the second file lacks a field
COPY t_order_a TO 'test/data/shapefile_column_order/missing_column/a.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (SELECT geom, fid, "SP_ID" FROM t_order_b) TO 'test/data/shapefile_column_order/missing_column/b.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');

-- the second file has an extra field
COPY t_order_a TO 'test/data/shapefile_column_order/extra_column/a.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (SELECT *, 'x' AS extra FROM t_order_b) TO 'test/data/shapefile_column_order/extra_column/b.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');

-- the second file has a field of another type
COPY t_order_a TO 'test/data/shapefile_column_order/different_type/a.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (SELECT * REPLACE ('two' AS fid) FROM t_order_b) TO 'test/data/shapefile_column_order/different_type/b.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');

-- Shapefiles to test that a file with no rows doesn't stop the scan.
-- The directories under test/data/shapefile_empty/ must exist.
CREATE TABLE t_empty AS
    SELECT * FROM (VALUES
        (ST_Point(1, 2), 1.0, 'name-1'),
        (ST_Point(3, 4), 2.0, 'name-2'),
        (ST_Point(5, 6), 3.0, 'name-3'),
        (ST_Point(7, 8), 4.0, 'name-4'),
        (ST_Point(9, 10), 5.0, 'name-5')
    ) t(geom, fid, name);

-- the first file has no rows
COPY (FROM t_empty WHERE false) TO 'test/data/shapefile_empty/first/a.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (FROM t_empty WHERE fid <= 2) TO 'test/data/shapefile_empty/first/b.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');

-- the file in the middle has no rows
COPY (FROM t_empty WHERE fid <= 2) TO 'test/data/shapefile_empty/middle/a.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (FROM t_empty WHERE false) TO 'test/data/shapefile_empty/middle/b.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
COPY (FROM t_empty WHERE fid > 2) TO 'test/data/shapefile_empty/middle/c.shp'
    WITH (FORMAT GDAL, DRIVER 'ESRI Shapefile', LAYER_CREATION_OPTIONS 'ENCODING=UTF-8');
