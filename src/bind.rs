use crate::config::{Kind, Parameter, Statement};
use crate::payload::{SinkRecordPayload, value::Value};
use serde_json::value::RawValue;
use sqlx::postgres::{PgArgumentBuffer, PgTypeInfo};
use sqlx::types::{
    BigDecimal, Json, Uuid,
    chrono::{DateTime, NaiveDate, Utc},
};
use sqlx::{Arguments, Database, Encode, MySql, Postgres, Sqlite, Type, encode::IsNull};
use tenon_plugin_sdk::Error;

// SQLx normally sends Json<T> as JSONB. PostgreSQL's JSON wire format
// preserves the original JSON text, including whitespace and duplicate keys.
struct PgJson<'a>(&'a str);

impl Type<Postgres> for PgJson<'_> {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_name("json")
    }
}

impl Encode<'_, Postgres> for PgJson<'_> {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, Error> {
        buf.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }
}

fn string(v: &Value) -> Result<&str, Error> {
    match v {
        Value::StringValue(s) => Ok(s),
        _ => Err("expected string".into()),
    }
}

fn integer(v: &Value) -> Result<i64, Error> {
    match v {
        Value::IntValue(n) => Ok(*n),
        Value::UintValue(n) => Ok(i64::try_from(*n)?),
        _ => Err("expected integer".into()),
    }
}

fn timestamp(v: &Value) -> Result<DateTime<Utc>, Error> {
    DateTime::from_timestamp_millis(integer(v)?).ok_or_else(|| "invalid Unix milliseconds".into())
}

fn json(v: &Value) -> Result<&RawValue, Error> {
    Ok(serde_json::from_str(string(v)?)?)
}

fn number(v: &Value) -> Result<f64, Error> {
    match v {
        Value::DoubleValue(n) if n.is_finite() => Ok(*n),
        _ => Err("expected finite double".into()),
    }
}

fn decimal(v: &Value) -> Result<BigDecimal, Error> {
    Ok(string(v)?.parse()?)
}

pub trait Backend: Database {
    fn supports(kind: Kind) -> bool;

    fn add<'a>(
        args: &mut Self::Arguments<'a>,
        kind: Kind,
        value: Option<&'a Value>,
    ) -> Result<(), Error>;

    fn arguments<'a>(
        statement: &Statement,
        record: &'a SinkRecordPayload,
    ) -> Result<Self::Arguments<'a>, Error> {
        let mut args = Self::Arguments::default();
        for Parameter { field, kind } in &statement.parameters {
            let input = record
                .values
                .get(field)
                .and_then(|v| v.value.as_ref())
                .ok_or_else(|| format!("missing field {field:?}"))?;
            let value = match input {
                Value::NullValue(0) => None,
                Value::NullValue(_) => {
                    return Err(format!("invalid null marker in {field:?}").into());
                }
                other => Some(other),
            };
            Self::add(&mut args, *kind, value)
                .map_err(|e| format!("field {field:?} ({kind:?}): {e}"))?;
        }
        Ok(args)
    }
}

// Let each concrete SQLx Arguments type encode the same portable values.
// Option<T> supplies the SQL type even for an explicit NULL.
macro_rules! bind_values {
    ($args:expr, $kind:expr, $value:expr, $($specific:pat => $expr:expr),* $(,)?) => {{
        let input = $value;
        match $kind {
            Kind::Bool => $args.add(input.map(|v| match v {
                Value::BoolValue(b) => Ok(*b), _ => Err("expected boolean"),
            }).transpose()?),
            Kind::Int16 => $args.add(input.map(integer).transpose()?.map(i16::try_from).transpose()?),
            Kind::Int32 => $args.add(input.map(integer).transpose()?.map(i32::try_from).transpose()?),
            Kind::Int64 => $args.add(input.map(integer).transpose()?),
            Kind::Float32 => {
                let value = input.map(number).transpose()?.map(|n| n as f32);
                if value.is_some_and(|n| !n.is_finite()) { return Err("float32 overflow".into()); }
                $args.add(value)
            }
            Kind::Float64 => $args.add(input.map(number).transpose()?),
            Kind::String => $args.add(input.map(string).transpose()?),
            Kind::Bytes => $args.add(input.map(|v| match v {
                Value::BytesValue(b) => Ok(b.as_slice()), _ => Err("expected bytes"),
            }).transpose()?),
            Kind::Json => $args.add(input.map(json).transpose()?.map(Json)),
            Kind::Date => $args.add(input.map(string).transpose()?.map(str::parse::<NaiveDate>).transpose()?),
            Kind::Uuid => $args.add(input.map(string).transpose()?.map(Uuid::parse_str).transpose()?),
            $($specific => $args.add($expr),)*
            _ => Err("unsupported parameter type for this backend".into()),
        }
    }};
}

impl Backend for Postgres {
    fn supports(kind: Kind) -> bool {
        !matches!(kind, Kind::MySqlUint64 | Kind::SqliteDatetimeText)
    }

    fn add<'a>(
        args: &mut Self::Arguments<'a>,
        kind: Kind,
        v: Option<&'a Value>,
    ) -> Result<(), Error> {
        bind_values!(args, kind, v,
            Kind::Decimal => v.map(decimal).transpose()?,
            Kind::TimestampMillis => v.map(timestamp).transpose()?,
            Kind::PgJson => v.map(json).transpose()?.map(|j| PgJson(j.get())),
            Kind::PgJsonb => v.map(json).transpose()?.map(Json),
        )
    }
}

impl Backend for MySql {
    fn supports(kind: Kind) -> bool {
        !matches!(
            kind,
            Kind::PgJson | Kind::PgJsonb | Kind::SqliteDatetimeText
        )
    }

    fn add<'a>(
        args: &mut Self::Arguments<'a>,
        kind: Kind,
        v: Option<&'a Value>,
    ) -> Result<(), Error> {
        bind_values!(args, kind, v,
            Kind::Decimal => v.map(decimal).transpose()?,
            Kind::TimestampMillis => v.map(timestamp).transpose()?.map(|t| t.naive_utc()),
            Kind::MySqlUint64 => v.map(|value| match value {
                Value::UintValue(n) => Ok(*n),
                Value::IntValue(n) if *n >= 0 => Ok(*n as u64),
                _ => Err("expected unsigned integer"),
            }).transpose()?,
        )
    }
}

impl Backend for Sqlite {
    fn supports(kind: Kind) -> bool {
        !matches!(
            kind,
            Kind::PgJson | Kind::PgJsonb | Kind::MySqlUint64 | Kind::Decimal
        )
    }

    fn add<'a>(
        args: &mut Self::Arguments<'a>,
        kind: Kind,
        v: Option<&'a Value>,
    ) -> Result<(), Error> {
        bind_values!(args, kind, v,
            Kind::TimestampMillis => v.map(integer).transpose()?,
            Kind::SqliteDatetimeText => v.map(timestamp).transpose()?.map(|t| t.to_rfc3339()),
        )
    }
}
