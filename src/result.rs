//! Harper's JSON results as SpelaionDB's (ADR-056, point 3): one row per record.
//!
//! The `sql` operation answers a `SELECT` with a list of records, each an object (a table's
//! record, its `__createdtime__` and `__updatedtime__` included when `*` asks for them, or a
//! projection's row). The whole result arrives in one answer, so the columns are read from every
//! row, not from the first ones:
//!
//! - The columns are every field in the order it is first seen, at most [`MAX_FIELDS`] of them;
//!   the fields past that go, per row, into a last column `…` as a JSON object. A value that is
//!   not an object is a row with one column, `value`.
//! - A column whose values are all integers is an integer; one with a fraction is a float, and
//!   an integer past 64 bits is exact text; a boolean a boolean; a string text. Objects and
//!   arrays are JSON cells. A column whose values mix types is JSON too (`mixed`), so a column
//!   never changes type. Native types are JSON's: `number`, `string`, `boolean`, `object`,
//!   `array`.
//! - Numbers keep the text the server wrote (`serde_json`'s `arbitrary_precision`): nothing is
//!   rounded through a float on its way to a cell.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
};
use serde_json::{Map, Value};
use spelaion_driver_api::{ColumnMeta, DriverError, LogicalType, Result, ResultSchema};

/// How many fields become columns of their own; the rest go into the `…` column.
pub const MAX_FIELDS: usize = 256;

/// The column that holds, per row, the fields past [`MAX_FIELDS`].
pub const REST: &str = "…";

/// The rows of `results`: each element an object (anything else is given a column `value`).
pub fn rows(results: Vec<Value>) -> Vec<Map<String, Value>> {
    results
        .into_iter()
        .map(|item| match item {
            Value::Object(map) => map,
            other => Map::from_iter([("value".to_string(), other)]),
        })
        .collect()
}

/// How a column is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Int,
    Float,
    Decimal,
    Text,
    Bool,
    Json,
}

impl Reader {
    fn logical(self) -> LogicalType {
        match self {
            Reader::Int => LogicalType::Int,
            Reader::Float => LogicalType::Float,
            Reader::Decimal => LogicalType::Decimal,
            Reader::Text => LogicalType::Text,
            Reader::Bool => LogicalType::Bool,
            Reader::Json => LogicalType::Json,
        }
    }
}

/// A value's reader and JSON type.
type Kind = (Reader, &'static str);

/// One value's reader and JSON type.
fn kind(value: &Value) -> Kind {
    match value {
        Value::Null => (Reader::Text, "null"),
        Value::Bool(_) => (Reader::Bool, "boolean"),
        Value::Number(n) if n.as_i64().is_some() => (Reader::Int, "number"),
        // An integer past 64 bits, which a float would round: exact text.
        Value::Number(n) if !n.to_string().contains(['.', 'e', 'E']) => (Reader::Decimal, "number"),
        Value::Number(_) => (Reader::Float, "number"),
        Value::String(_) => (Reader::Text, "string"),
        Value::Array(_) => (Reader::Json, "array"),
        Value::Object(_) => (Reader::Json, "object"),
    }
}

/// The kind of a column that holds values of both kinds: integers and floats are floats, any
/// number past 64 bits makes the column exact text; anything else is JSON, `mixed`.
fn merged(a: Kind, b: Kind) -> Kind {
    if a == b {
        return a;
    }
    match (a.0, b.0) {
        (Reader::Int | Reader::Float, Reader::Int | Reader::Float) => (Reader::Float, "number"),
        (Reader::Decimal, Reader::Int | Reader::Float | Reader::Decimal)
        | (Reader::Int | Reader::Float, Reader::Decimal) => (Reader::Decimal, "number"),
        _ => (Reader::Json, "mixed"),
    }
}

/// A result's columns: their names, with how each is read and its native type.
struct Column {
    name: String,
    reader: Reader,
    native: String,
}

/// The names of the columns, in order, and whether some fields went past [`MAX_FIELDS`].
fn names(rows: &[Map<String, Value>]) -> (Vec<String>, bool) {
    let mut fields: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut more = false;
    for row in rows {
        for key in row.keys() {
            if seen.contains(key.as_str()) {
                continue;
            }
            if fields.len() < MAX_FIELDS {
                seen.insert(key.clone());
                fields.push(key.clone());
            } else {
                more = true;
            }
        }
    }
    (fields, more)
}

fn columns(rows: &[Map<String, Value>], names: &[String]) -> Vec<Column> {
    names
        .iter()
        .map(|name| {
            let mut seen: Option<Kind> = None;
            for row in rows {
                let Some(value) = row.get(name).filter(|v| !v.is_null()) else {
                    continue;
                };
                let this = kind(value);
                seen = Some(seen.map_or(this, |s| merged(s, this)));
            }
            let (reader, native) = seen.unwrap_or((Reader::Text, "null"));
            Column {
                name: name.clone(),
                reader,
                native: native.to_string(),
            }
        })
        .collect()
}

/// A result's schema, with its rows in batches.
pub type Batches = (Arc<ResultSchema>, Vec<RecordBatch>);

/// The result's schema and its rows as batches of `batch_size`; `None` when it has no rows.
pub fn batches(rows: &[Map<String, Value>], batch_size: usize) -> Result<Option<Batches>> {
    if rows.is_empty() {
        return Ok(None);
    }
    let (names, more) = names(rows);
    let mut columns = columns(rows, &names);
    if more {
        columns.push(Column {
            name: REST.to_string(),
            reader: Reader::Json,
            native: "object".to_string(),
        });
    }
    let schema = Arc::new(ResultSchema::new(
        columns
            .iter()
            .map(|c| ColumnMeta {
                name: c.name.clone(),
                logical: c.reader.logical(),
                native_type: c.native.clone(),
                native_id: None,
                origin: None,
            })
            .collect(),
    ));
    let mut out = Vec::new();
    for chunk in rows.chunks(batch_size.max(1)) {
        let arrays: Vec<ArrayRef> = columns
            .iter()
            .map(|column| {
                if more && column.name == REST && column.reader == Reader::Json {
                    rest(chunk, &names)
                } else {
                    array(column, chunk)
                }
            })
            .collect::<Result<_>>()?;
        out.push(
            RecordBatch::try_new(schema.arrow.clone(), arrays)
                .map_err(|e| DriverError::Other(format!("building a batch: {e}")))?,
        );
    }
    Ok(Some((schema, out)))
}

/// The `…` column: per row, the fields that have no column of their own, as one object.
fn rest(rows: &[Map<String, Value>], names: &[String]) -> Result<ArrayRef> {
    let mut b = StringBuilder::new();
    for row in rows {
        let left: Map<String, Value> = row
            .iter()
            .filter(|(k, _)| !names.contains(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if left.is_empty() {
            b.append_null();
        } else {
            b.append_value(Value::Object(left).to_string());
        }
    }
    Ok(Arc::new(b.finish()))
}

/// The cell of `row` in `column`, `None` for a null or a field it does not have.
fn cell<'a>(row: &'a Map<String, Value>, column: &Column) -> Option<&'a Value> {
    row.get(&column.name).filter(|v| !v.is_null())
}

fn array(column: &Column, rows: &[Map<String, Value>]) -> Result<ArrayRef> {
    let cell = |row| cell(row, column);
    Ok(match column.reader {
        Reader::Int => {
            let mut b = Int64Builder::new();
            for row in rows {
                b.append_option(cell(row).and_then(Value::as_i64));
            }
            Arc::new(b.finish())
        }
        Reader::Float => {
            let mut b = Float64Builder::new();
            for row in rows {
                b.append_option(cell(row).and_then(Value::as_f64));
            }
            Arc::new(b.finish())
        }
        Reader::Bool => {
            let mut b = BooleanBuilder::new();
            for row in rows {
                b.append_option(cell(row).and_then(Value::as_bool));
            }
            Arc::new(b.finish())
        }
        Reader::Decimal | Reader::Text => {
            let mut b = StringBuilder::new();
            for row in rows {
                match cell(row) {
                    None => b.append_null(),
                    Some(Value::String(s)) => b.append_value(s),
                    // A number as the server wrote it.
                    Some(other) => b.append_value(other.to_string()),
                }
            }
            Arc::new(b.finish())
        }
        Reader::Json => {
            let mut b = StringBuilder::new();
            for row in rows {
                match cell(row) {
                    None => b.append_null(),
                    Some(value) => b.append_value(value.to_string()),
                }
            }
            Arc::new(b.finish())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Float64Array, Int64Array, StringArray};

    fn parse(json: &str) -> Vec<Map<String, Value>> {
        rows(serde_json::from_str(json).unwrap())
    }

    #[test]
    fn fields_become_columns_in_the_order_they_are_first_seen() {
        let rows = parse(
            r#"[{"id":"o1","name":"Ada","big":12345678901234,"tags":["a"],"addr":{"city":"x"}},
                {"id":"o2","name":"Bob","extra":true}]"#,
        );
        let (schema, batches) = batches(&rows, 10).unwrap().unwrap();
        let header: Vec<(&str, LogicalType, &str)> = schema
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.logical, c.native_type.as_str()))
            .collect();
        assert_eq!(
            header,
            [
                ("id", LogicalType::Text, "string"),
                ("name", LogicalType::Text, "string"),
                ("big", LogicalType::Int, "number"),
                ("tags", LogicalType::Json, "array"),
                ("addr", LogicalType::Json, "object"),
                ("extra", LogicalType::Bool, "boolean"),
            ]
        );
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let big = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(big.value(0), 12345678901234);
        assert!(big.is_null(1));
    }

    #[test]
    fn big_numbers_stay_exact_and_mixed_columns_are_json() {
        let rows = parse(
            r#"[{"d":123456789012345678901234567890,"x":1.5,"n":1,"m":1},
                {"d":0.1,"x":2,"n":2.5,"m":"one"}]"#,
        );
        let (schema, batches) = batches(&rows, 10).unwrap().unwrap();
        let logical: Vec<LogicalType> = schema.columns.iter().map(|c| c.logical).collect();
        assert_eq!(
            logical,
            [
                LogicalType::Decimal,
                LogicalType::Float,
                LogicalType::Float,
                LogicalType::Json
            ]
        );
        assert_eq!(schema.columns[3].native_type, "mixed");
        let d = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(d.value(0), "123456789012345678901234567890");
        let n = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!((n.value(0), n.value(1)), (1.0, 2.5));
        let m = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((m.value(0), m.value(1)), ("1", "\"one\""));
    }

    #[test]
    fn fields_past_the_limit_go_into_the_rest_column() {
        let mut row = Map::new();
        for i in 0..MAX_FIELDS + 2 {
            row.insert(format!("f{i}"), Value::from(i));
        }
        let (schema, batches) = batches(&[row], 10).unwrap().unwrap();
        assert_eq!(schema.columns.len(), MAX_FIELDS + 1);
        assert_eq!(schema.columns[MAX_FIELDS].name, REST);
        let rest = batches[0]
            .column(MAX_FIELDS)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(rest.value(0), r#"{"f256":256,"f257":257}"#);
    }

    #[test]
    fn an_empty_result_has_no_columns_and_batches_respect_their_size() {
        assert!(batches(&parse("[]"), 10).unwrap().is_none());
        let many: Vec<String> = (0..5).map(|i| format!("{{\"n\":{i}}}")).collect();
        let rows = parse(&format!("[{}]", many.join(",")));
        let (_, batches) = batches(&rows, 2).unwrap().unwrap();
        let sizes: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(sizes, [2, 2, 1]);
    }

    #[test]
    fn a_raw_value_is_a_value_column() {
        let parsed = parse("[1, \"two\", null]");
        assert_eq!(parsed[0]["value"], Value::from(1));
        let (schema, _) = batches(&parsed, 10).unwrap().unwrap();
        assert_eq!(schema.columns[0].name, "value");
        assert_eq!(schema.columns[0].native_type, "mixed");
    }
}
