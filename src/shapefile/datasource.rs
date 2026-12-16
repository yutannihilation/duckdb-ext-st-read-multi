use std::path::Path;

use crate::types::{ColumnSpec, ColumnType};

use super::encoding::infer_encoding_from_cpg;

#[repr(C)]
pub struct ShapefileRow {
    pub geometry: Option<Vec<u8>>,
    pub record: ::shapefile::dbase::Record,
}

#[repr(C)]
pub struct ShapefileDataSource {
    pub rows: Vec<ShapefileRow>,
    pub filename: String,
    pub column_specs: Vec<ColumnSpec>,
}

impl ShapefileDataSource {
    pub(crate) fn new<P: AsRef<Path>>(
        path: P,
        user_encoding: Option<::shapefile::dbase::encoding::DynEncoding>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let path = path.as_ref();
        let dbf_path = path.with_extension("dbf");

        let encoding = user_encoding.or_else(|| {
            let cpg_path = path.with_extension("cpg");
            infer_encoding_from_cpg(&cpg_path)
        });

        let dbf_reader = match encoding {
            Some(encoding) => ::shapefile::dbase::ReaderBuilder::new()
                .with_encoding(encoding)
                .open(&dbf_path)?,
            None => ::shapefile::dbase::Reader::from_path(&dbf_path)?,
        };

        // Not sorted: the columns keep the field order of the .dbf file.
        let column_specs: Vec<ColumnSpec> = dbf_reader
            .fields()
            .iter()
            .map(|field| ColumnSpec {
                name: field.name().to_string(),
                column_type: field.field_type().into(),
            })
            .collect();

        let mut shape_reader = ::shapefile::ShapeReader::from_path(path)?;
        let mut dbf_reader = dbf_reader;

        // `shapefile::Reader::iter_shapes_and_records()` is not used here: the record iterator
        // of dbase skips the records flagged as deleted while the shape iterator returns every
        // shape, so the pairs get out of step after the first deleted record. Pair them by
        // index instead, and drop the shape of a deleted record as GDAL does.
        let dbf_header = dbf_reader.header();
        // Not `size_of_record` of the header, which is a u16: the record iterator advances by
        // the sum of the field lengths, which can be larger.
        let fields_size: i64 = dbf_reader
            .fields()
            .iter()
            .map(|field| i64::from(field.length()))
            .sum();
        let deleted = read_deletion_flags(
            &dbf_path,
            dbf_header.offset_to_first_record,
            fields_size,
            dbf_header.num_records,
        )?;
        let mut records = dbf_reader.iter_records();

        let mut rows: Vec<ShapefileRow> = Vec::new();
        for (index, shape) in shape_reader.iter_shapes().enumerate() {
            let shape = shape?;
            if deleted.get(index).copied().unwrap_or(false) {
                continue;
            }
            let Some(record) = records.next() else {
                break;
            };
            let record = record.map_err(::shapefile::Error::DbaseError)?;
            rows.push(ShapefileRow {
                geometry: shape_to_wkb(shape)?,
                record,
            });
        }

        Ok(ShapefileDataSource {
            rows,
            filename: path.to_string_lossy().into_owned(),
            column_specs,
        })
    }
}

impl From<::shapefile::dbase::FieldType> for ColumnType {
    fn from(value: ::shapefile::dbase::FieldType) -> Self {
        use ::shapefile::dbase::FieldType;

        match value {
            FieldType::Logical => Self::Boolean,
            FieldType::Integer => Self::Integer,
            FieldType::Numeric | FieldType::Float | FieldType::Currency | FieldType::Double => {
                Self::Double
            }
            FieldType::DateTime => Self::Timestamp,
            FieldType::Character | FieldType::Memo => Self::Varchar,
            FieldType::Date => Self::Date,
        }
    }
}

/// Reads the deletion flag (the first byte) of each record of a .dbf file, `true` meaning
/// deleted. `fields_size` is the size of a record without its deletion flag.
///
/// If the file ends before `num_records` records, the result is shorter than `num_records`;
/// reading the missing records is left to fail in the record iterator.
fn read_deletion_flags(
    dbf_path: &Path,
    offset_to_first_record: u16,
    fields_size: i64,
    num_records: u32,
) -> std::io::Result<Vec<bool>> {
    use std::io::{ErrorKind, Read, Seek, SeekFrom};

    const DELETED: u8 = 0x2A;

    let mut reader = std::io::BufReader::new(std::fs::File::open(dbf_path)?);
    reader.seek(SeekFrom::Start(offset_to_first_record.into()))?;

    let mut flags = Vec::new();
    let mut flag = [0u8; 1];
    for _ in 0..num_records {
        match reader.read_exact(&mut flag) {
            Ok(()) => flags.push(flag[0] == DELETED),
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        reader.seek_relative(fields_size)?;
    }

    Ok(flags)
}

fn shape_to_wkb(shape: ::shapefile::Shape) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
    if matches!(shape, ::shapefile::Shape::NullShape) {
        return Ok(None);
    }

    let geometry: geo_types::Geometry<f64> = shape.try_into()?;
    let mut buffer = Vec::new();
    wkb::writer::write_geometry(&mut buffer, &geometry, &Default::default())
        .map_err(|e| -> Box<dyn std::error::Error> { Box::new(e) })?;
    Ok(Some(buffer))
}
