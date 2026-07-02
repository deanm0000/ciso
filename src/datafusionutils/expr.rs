use datafusion::{arrow::datatypes::DataType, prelude::*};

use crate::datafusionutils::datetime::DateTimeExpr;
pub trait ExprUtils {
    // fn to_timestamp(self, format: Option<&str>, time_zone: Option<&str>) -> Expr;
    fn cast(self, data_type: DataType) -> Expr;
    fn dt(self) -> DateTimeExpr;
}
impl ExprUtils for Expr {
    /// Create a cast expression
    fn cast(self, data_type: DataType) -> Expr {
        cast(self, data_type)
    }

    /// Access date/time related functions for the expression
    fn dt(self) -> DateTimeExpr {
        DateTimeExpr::new(self)
    }
}
