"""Generate Shapefiles whose .dbf has records flagged as deleted.

DuckDB's COPY cannot delete a feature, so these are not in generate_test_data.sql.
GDAL deletes a feature by setting the deletion flag of its .dbf record and keeps the
shape in the .shp; with AUTO_REPACK=NO it does not remove them when the file is closed.

Requires the GDAL Python bindings. Run from the repository root:

    python3 generate_test_data_deleted_records.py
"""

import os

from osgeo import gdal, ogr

gdal.UseExceptions()

OUT_DIR = "test/data/shapefile_deleted_record"

POINTS = [(1, 1, "one"), (2, 2, "two"), (3, 3, "three")]


def write(name, deleted_fids):
    path = os.path.join(OUT_DIR, f"{name}.shp")
    driver = ogr.GetDriverByName("ESRI Shapefile")
    if os.path.exists(path):
        driver.DeleteDataSource(path)

    ds = driver.CreateDataSource(path)
    layer = ds.CreateLayer(name, geom_type=ogr.wkbPoint, options=["ENCODING=UTF-8"])
    layer.CreateField(ogr.FieldDefn("id", ogr.OFTInteger))
    layer.CreateField(ogr.FieldDefn("name", ogr.OFTString))
    for i, (x, y, label) in enumerate(POINTS, start=1):
        feature = ogr.Feature(layer.GetLayerDefn())
        feature.SetField("id", i)
        feature.SetField("name", label)
        feature.SetGeometry(ogr.CreateGeometryFromWkt(f"POINT ({x} {y})"))
        layer.CreateFeature(feature)
    ds = None

    ds = gdal.OpenEx(path, gdal.OF_VECTOR | gdal.OF_UPDATE, open_options=["AUTO_REPACK=NO"])
    layer = ds.GetLayer(0)
    for fid in deleted_fids:
        layer.DeleteFeature(fid)
    ds = None


os.makedirs(OUT_DIR, exist_ok=True)

# the second of three records is deleted
write("second_deleted", [1])

# all three records are deleted
write("all_deleted", [0, 1, 2])
