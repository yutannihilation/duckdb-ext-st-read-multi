use crate::types::ColumnSpec;
use std::path::Path;

// glob() doesn't handle tilda, so I have to.
pub fn expand_tilde(path: &str) -> String {
    if path.starts_with('~') {
        if let Some(home) = home::home_dir() {
            path.replacen('~', &home.to_string_lossy(), 1)
        } else {
            path.to_string()
        }
    } else {
        path.to_string()
    }
}

pub fn is_geojson<P: AsRef<Path>>(path: P) -> bool {
    match path.as_ref().extension() {
        Some(ext) => ext.to_string_lossy() == "geojson",
        None => false,
    }
}

pub fn is_gpkg<P: AsRef<Path>>(path: P) -> bool {
    match path.as_ref().extension() {
        Some(ext) => ext.to_string_lossy() == "gpkg",
        None => false,
    }
}

pub fn is_shp<P: AsRef<Path>>(path: P) -> bool {
    match path.as_ref().extension() {
        Some(ext) => ext.to_string_lossy() == "shp",
        None => false,
    }
}

pub fn validate_schema(
    existing_specs: &[ColumnSpec],
    new_specs: &[ColumnSpec],
    file_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    // Check if the number of columns matches
    if existing_specs.len() != new_specs.len() {
        return Err(format!(
            "Schema mismatch in {}: expected {} columns, found {}",
            file_path.to_string_lossy().replace('\\', "/"),
            existing_specs.len(),
            new_specs.len()
        )
        .into());
    }

    // The comparison is positional: both lists must be in the same column order
    for (i, (existing, local)) in existing_specs.iter().zip(new_specs.iter()).enumerate() {
        if existing.name != local.name {
            return Err(format!(
                "Schema mismatch in {}: column {} has name '{}', expected '{}'",
                file_path.to_string_lossy().replace('\\', "/"),
                i,
                local.name,
                existing.name
            )
            .into());
        }

        if existing.column_type != local.column_type {
            return Err(format!(
                "Schema mismatch in {}: column '{}' has type {:?}, expected {:?}",
                file_path.to_string_lossy().replace('\\', "/"),
                local.name,
                local.column_type,
                existing.column_type
            )
            .into());
        }
    }

    Ok(())
}

/// Checks that no column name appears twice in a file.
pub fn validate_unique_names(
    specs: &[ColumnSpec],
    file_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut seen = std::collections::HashSet::new();
    for spec in specs {
        if !seen.insert(spec.name.as_str()) {
            return Err(format!(
                "Duplicate column name '{}' in {}",
                spec.name,
                file_path.to_string_lossy().replace('\\', "/")
            )
            .into());
        }
    }

    Ok(())
}

/// Like `validate_schema`, but ignores the order of the columns. Use this only for the
/// formats whose rows are filled by column name, not by position.
pub fn validate_schema_by_name(
    existing_specs: &[ColumnSpec],
    new_specs: &[ColumnSpec],
    file_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let mismatch = |detail: String| -> Box<dyn std::error::Error> {
        format!(
            "Schema mismatch in {}: {detail}",
            file_path.to_string_lossy().replace('\\', "/")
        )
        .into()
    };

    for existing in existing_specs {
        let Some(local) = new_specs.iter().find(|s| s.name == existing.name) else {
            return Err(mismatch(format!("column '{}' is missing", existing.name)));
        };

        if existing.column_type != local.column_type {
            return Err(mismatch(format!(
                "column '{}' has type {:?}, expected {:?}",
                local.name, local.column_type, existing.column_type
            )));
        }
    }

    for local in new_specs {
        if !existing_specs.iter().any(|s| s.name == local.name) {
            return Err(mismatch(format!("unexpected column '{}'", local.name)));
        }
    }

    // The names match both ways, so the counts can differ only by duplicated names.
    if existing_specs.len() != new_specs.len() {
        return Err(mismatch(format!(
            "expected {} columns, found {}",
            existing_specs.len(),
            new_specs.len()
        )));
    }

    Ok(())
}
