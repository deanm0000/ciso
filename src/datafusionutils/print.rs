use anyhow::Result;
use datafusion::{
    arrow::{
        compute::concat_batches,
        util::{
            display::{ArrayFormatterFactory, DurationFormat, FormatOptions},
            pretty::pretty_format_batches_with_options,
        },
    },
    prelude::*,
};
use std::{borrow::Cow, sync::Arc};

pub struct PprintBuilder<'a> {
    df: DataFrame,
    max_rows: usize,
    format_options: FormatOptions<'a>,
}
impl<'a> PprintBuilder<'a> {
    pub fn new(df: DataFrame) -> Self {
        Self {
            df,
            max_rows: 20,
            format_options: FormatOptions::new()
                .with_display_error(true)
                .with_types_info(true)
                .with_quoted_strings(true),
        }
    }

    pub fn with_max_rows(self, max_rows: usize) -> Self {
        Self { max_rows, ..self }
    }

    pub fn with_display_error(self, display_error: bool) -> Self {
        Self {
            format_options: self.format_options.with_display_error(display_error),
            ..self
        }
    }

    pub fn with_null(self, null: &'a str) -> Self {
        Self {
            format_options: self.format_options.with_null(null),
            ..self
        }
    }

    pub fn with_date_format(self, date_format: Option<&'a str>) -> Self {
        Self {
            format_options: self.format_options.with_date_format(date_format),
            ..self
        }
    }

    pub fn with_datetime_format(self, datetime_format: Option<&'a str>) -> Self {
        Self {
            format_options: self.format_options.with_datetime_format(datetime_format),
            ..self
        }
    }

    pub fn with_timestamp_format(self, timestamp_format: Option<&'a str>) -> Self {
        Self {
            format_options: self.format_options.with_timestamp_format(timestamp_format),
            ..self
        }
    }

    pub fn with_timestamp_tz_format(self, timestamp_tz_format: Option<&'a str>) -> Self {
        Self {
            format_options: self
                .format_options
                .with_timestamp_tz_format(timestamp_tz_format),
            ..self
        }
    }

    pub fn with_time_format(self, time_format: Option<&'a str>) -> Self {
        Self {
            format_options: self.format_options.with_time_format(time_format),
            ..self
        }
    }

    pub fn with_duration_format(self, duration_format: DurationFormat) -> Self {
        Self {
            format_options: self.format_options.with_duration_format(duration_format),
            ..self
        }
    }

    pub fn with_types_info(self, types_info: bool) -> Self {
        Self {
            format_options: self.format_options.with_types_info(types_info),
            ..self
        }
    }

    pub fn with_quoted_strings(self, quoted_strings: bool) -> Self {
        Self {
            format_options: self.format_options.with_quoted_strings(quoted_strings),
            ..self
        }
    }

    pub fn with_formatter_factory(
        self,
        formatter_factory: Option<&'a dyn ArrayFormatterFactory>,
    ) -> Self {
        Self {
            format_options: self
                .format_options
                .with_formatter_factory(formatter_factory),
            ..self
        }
    }
    pub async fn print(self) -> Result<()> {
        pprint_with_options(&self.df, self.max_rows, self.format_options).await?;
        Ok(())
    }
}
async fn pprint_with_options<'a>(
    df: &DataFrame,
    max_rows: usize,
    format_options: FormatOptions<'a>,
) -> Result<()> {
    let batches = df.clone().collect().await?;
    let schema = Arc::new(df.schema().as_arrow().clone());
    let mut batch = concat_batches(&schema, &batches)?;
    let num_rows = batch.num_rows();
    let num_cols = batch.num_columns();
    if num_rows > max_rows {
        let head_size = max_rows / 2;
        let tail_size = max_rows - head_size;
        let head = batch.slice(0, head_size);
        let tail = batch.slice(num_rows - tail_size, tail_size);
        batch = concat_batches(&schema, &[head, tail])?;
    }
    let formatted = pretty_format_batches_with_options(&[batch], &format_options)?.to_string();
    if num_rows <= max_rows {
        println!("shape: ({}, {})\n{}", num_rows, num_cols, formatted);
        return Ok(());
    }
    let mut lines: Vec<Cow<'_, str>> = formatted.lines().map(Cow::Borrowed).collect();
    let q_lines = lines.len();
    let tail_str_size = max_rows - max_rows / 2 + 1;
    let chars = lines[q_lines - tail_str_size].chars().count();
    let mut new_line = String::new();
    new_line.push('|');
    let space = chars - 5;
    let half_space = space / 2;
    let first_filler = " ".repeat(half_space);
    let second_filler = " ".repeat(space - half_space);
    new_line.push_str(&first_filler);
    new_line.push_str("...");
    new_line.push_str(&second_filler);
    new_line.push('|');

    let insert_at = lines.len().saturating_sub(tail_str_size);
    lines.insert(insert_at, Cow::Owned(new_line));
    let formatted = lines.join("\n");

    println!("shape: ({}, {})\n{}", num_rows, num_cols, formatted);

    Ok(())
}
