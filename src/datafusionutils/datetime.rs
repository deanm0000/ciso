use datafusion::{
    arrow::datatypes::{DataType, TimeUnit},
    prelude::*,
};
use std::sync::Arc;

pub struct DateTimeExpr(Expr);
impl DateTimeExpr {
    pub fn new(expr: Expr) -> Self {
        DateTimeExpr(expr)
    }
    pub fn to_timestamp(self, format: Option<&str>, time_zone: Option<&str>) -> Expr {
        let args = match (time_zone, format) {
            (Some(tz), Some(fmt)) => vec![self.0, lit(fmt), lit(tz)],
            (Some(tz), None) => vec![self.0, lit("%Y-%m-%dT%H:%M:%S"), lit(tz)],
            (None, Some(fmt)) => vec![self.0, lit(fmt)],
            (None, None) => vec![self.0],
        };
        let expr = to_timestamp_micros(args);
        match time_zone {
            Some(tz) => cast(
                expr,
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(tz))),
            ),
            None => expr,
        }
    }
    pub fn date_trunc(self, unit: &str) -> Expr {
        date_trunc(lit(unit), self.0)
    }
}
