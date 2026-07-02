use anyhow::Result;
use datafusion::prelude::*;
use std::borrow::Cow;

use crate::datafusionutils::print::PprintBuilder;

pub trait DfUtils {
    fn join_c(
        self,
        other: DataFrame,
        join_type: JoinType,
        left_keys: &[&str],
        right_keys: &[&str],
        filter: Option<Expr>,
    ) -> Result<DataFrame>;
    fn pprint_builder<'a>(self) -> PprintBuilder<'a>;
    async fn pprint(self) -> Result<()>;
}
impl DfUtils for DataFrame {
    fn join_c(
        self,
        other: DataFrame,
        join_type: JoinType,
        left_keys: &[&str],
        right_keys: &[&str],
        filter: Option<Expr>,
    ) -> Result<DataFrame> {
        let mut adjusted_right_keys: Vec<Cow<'_, str>> = Vec::with_capacity(right_keys.len());
        let mut other = other;
        let mut drop_columns_idx: Vec<usize> = Vec::new();
        for (i, &rk) in right_keys.iter().enumerate() {
            if left_keys.contains(&rk) {
                let new_col_name = format!("{}_right", rk);
                adjusted_right_keys.push(Cow::Owned(new_col_name.clone()));
                other = other.with_column_renamed(rk, &new_col_name)?;
                drop_columns_idx.push(i);
            } else {
                adjusted_right_keys.push(Cow::Borrowed(rk));
            }
        }

        let joined_df = self.join(
            other,
            join_type,
            left_keys,
            &adjusted_right_keys
                .iter()
                .map(|s| s.as_ref())
                .collect::<Vec<&str>>(),
            filter,
        )?;

        let drop_columns = drop_columns_idx
            .iter()
            .map(|&i| adjusted_right_keys[i].as_ref())
            .collect::<Vec<&str>>();
        Ok(joined_df.drop_columns(&drop_columns)?)
    }
    async fn pprint(self) -> Result<()> {
        self.pprint_builder().print().await
    }
    fn pprint_builder<'a>(self) -> PprintBuilder<'a>
    where
        Self: Sized,
    {
        PprintBuilder::new(self.clone())
    }
}
