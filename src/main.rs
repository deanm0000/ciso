use anyhow::{Context, Result};
use datafusion::{
    arrow::{
        array::Array,
        datatypes::{DataType, TimeUnit},
    },
    prelude::*,
};
mod datafusionutils;
use datafusionutils::{DfUtils, ExprUtils};
use reqwest::Client;
use std::{io::Cursor, sync::Arc};
use tempfile::NamedTempFile;
use zip::ZipArchive;

#[tokio::main]
async fn main() -> Result<()> {
    let url = "https://oasis.caiso.com/oasisapi/GroupZip?groupid=DAM_LMP_GRP&startdatetime=20260630T07:00-0000&resultformat=6&version=12";

    let ppt = col("utc_begin").cast(DataType::Timestamp(
        TimeUnit::Microsecond,
        Some(Arc::from("America/Los_Angeles")),
    ));
    let df = get_da_from_url(url)
        .await?
        .sort_by(vec![col("utc_begin"), col("node")])?
        .select(vec![
            ppt.clone().alias("ppt_begin"),
            ppt.dt()
                .date_trunc("day")
                .cast(DataType::Date32)
                .alias("day"),
            col("node"),
            col("da_lmp"),
            col("da_mce"),
            col("da_mcc"),
            col("da_mcl"),
            col("da_mghg"),
        ])?;

    df.pprint_builder().with_max_rows(30).print().await?;
    Ok(())
}

async fn get_col_value(df: &DataFrame, col_name: &str, prefix: Option<&str>) -> Result<String> {
    let col_header = df
        .clone()
        .select(vec![col(col_name)])?
        .distinct()?
        .collect()
        .await?;

    if col_header.len() == 0 {
        return Err(anyhow::anyhow!("no record batches: {:?}", col_header));
    }
    if col_header.len() > 1 {
        return Err(anyhow::anyhow!(
            "multiple {} record batches found: {:?}",
            col_name,
            col_header
        ));
    }
    let col_header = col_header[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .context(format!(
            "failed to downcast {} column to StringArray",
            col_name
        ))?;
    if col_header.len() != 1 {
        return Err(anyhow::anyhow!(
            "unexpected number of {} values: {:?}",
            col_name,
            col_header
        ));
    }
    let value = col_header.value(0);
    match prefix {
        Some(p) => Ok(format!("{}{}", p, value).to_ascii_lowercase()),
        None => Ok(value.to_string().to_ascii_lowercase()),
    }
}

async fn get_da_from_url(url: &str) -> Result<DataFrame> {
    let client = Client::new();
    let resp = client.get(url).send().await?;
    let bytes = resp.bytes().await?;
    let reader = Cursor::new(bytes);
    let mut zip = ZipArchive::new(reader)?;
    let ctx = SessionContext::new();
    let mut df: Option<DataFrame> = None;
    let keep_cols = vec![
        col("\"INTERVALSTARTTIME_GMT\"")
            .dt()
            .to_timestamp(Some("%Y-%m-%dT%H:%M:%S"), Some("UTC"))
            .alias("utc_begin"),
        col("\"NODE\"").alias("node"),
        col("\"LMP_TYPE\"").alias("lmp_type"),
        col("\"MW\"").alias("mw"),
    ];
    for i in 0..zip.len() {
        let mut file = zip.by_index(i)?;
        let name = file.name().to_string();

        if name.ends_with(".csv") {
            let mut temp_file = NamedTempFile::with_suffix(".csv")?;
            std::io::copy(&mut file, &mut temp_file)?;

            let t_path_str = temp_file.path().to_str().context("no name for temp file")?;
            let new_df = ctx
                .read_csv(t_path_str, CsvReadOptions::new())
                .await?
                .select(keep_cols.clone())?
                .cache()
                .await?;
            let col_header = get_col_value(&new_df, "lmp_type", Some("da_")).await?;
            let new_df = new_df.select(vec![
                col("utc_begin"),
                col("node"),
                col("mw").alias(&col_header),
            ])?;
            // .alias("new")?;

            df = match df {
                Some(existing_df) => Some(existing_df.join_c(
                    new_df,
                    JoinType::Inner,
                    &["utc_begin", "node"],
                    &["utc_begin", "node"],
                    None,
                )?),
                None => Some(new_df),
            };
            // if let Some(df) = &df {
            //     df.clone().limit(0, Some(5))?.show().await?;
            //     println!(
            //         "Current DataFrame has {} rows and {} columns",
            //         df.clone().count().await?,
            //         df.schema().fields().len()
            //     );
            // }
        }
    }
    let combined_df = df.context("No CSV files found in the ZIP archive")?;
    let combined_df = combined_df.cache().await?;
    Ok(combined_df)
}
// DAM
// 'https://oasis.caiso.com/oasisapi/GroupZip?groupid=DAM_LMP_GRP&startdatetime=20260630T07:00-0000&resultformat=6&version=12'

#[cfg(test)]
mod tests {}
