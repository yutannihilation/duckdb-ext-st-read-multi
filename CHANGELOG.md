# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->
## [Unreleased] (ReleaseDate)

### Changed
- Migrate to `duckdb-neo` (DuckDB C API v2) and target DuckDB v2.0.0.
- **Breaking:** shapefile: Keep the field order of the `.dbf` file instead of sorting the
  attribute columns by name. When multiple Shapefiles are read, the order of the first file
  is used, and the other files may have the same fields in a different order.
  Queries that rely on the position of the columns (e.g. `INSERT INTO ... SELECT *` or
  `UNION ALL`) need to name the columns or use `BY NAME`.
- shapefile: A schema mismatch error now names the missing or unexpected column, and a
  `.dbf` file that repeats a field name is rejected with an error naming the file.

### Fixed
- Read the files after a GeoJSON or Shapefile file with no rows in a glob. The scan stopped at
  the empty file, so the files after it were silently not read.

## [v0.0.5] (2026-04-02)

- gpkg: Fix support on DATE and DATETIME (#49).
- gpkg: Fix handling of tables whose PK is not `fid` (#50).
- gpkg: Fix handling of BLOB columns (#51).

## [v0.0.4] (2026-02-07)

- Support Shapefile (#37).
- Add encoding arg (#38).
- gpkg: Support DATE and DATETIME (#39).

## [v0.0.3] (2025-06-11)

### Changed
- Renamed columns `filename` and `layer` to avoid conflicts with existing column names in the source data
- Refactored code to use cursors and offsets for better performance
- Updated rusqlite dependency from 0.32.1 to 0.36.0

### Fixed
- Fixed data chunk handling for both GeoJSON and GeoPackage formats

### Removed
- Removed unused imports

## [v0.0.2] (2025-06-10)

### Added
- Support for reading multiple GeoJSON files with glob patterns
- Support for reading GeoPackage files with multiple layers
- Added `filename` and `layer` columns to output to track data source

<!-- next-url -->
[Unreleased]: https://github.com/yutannihilation/duckdb-ext-st-read-multi/compare/v0.0.5...HEAD
[v0.0.5]: https://github.com/yutannihilation/duckdb-ext-st-read-multi/compare/v0.0.5...v0.0.5
[v0.0.5]: https://github.com/yutannihilation/duckdb-ext-st-read-multi/compare/v0.0.4...v0.0.5
[v0.0.4]: https://github.com/yutannihilation/duckdb-ext-st-read-multi/compare/v0.0.3...v0.0.4
[v0.0.3]: https://github.com/yutannihilation/duckdb-ext-st-read-multi/compare/v0.0.2...v0.0.3
[v0.0.2]: https://github.com/yutannihilation/duckdb-ext-st-read-multi/releases/tag/v0.0.2
