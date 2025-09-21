use std::env;

use bevy_reflect::Reflect;
use bytes::buf::Reader as BytesBufReader;
use bytes::Bytes;
use csv::Reader;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::date::{
    convert_period_to_quarter, get_financial_statement_init_year, get_years_from_init_year_to_now,
    make_fmp_urls_from_years,
};
use crate::helper::logger::DebugLogger;
use crate::http::fetch_csv_reader;

const TASK_STEP: u8 = 16;
const TABLE_NAME: &str = "balance_sheet_statement_growths";

pub async fn update_balance_sheet_statement_growths(
    current_task_step: &mut u8,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("Balance Sheet Statement Growths");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        let api_urls = make_api_urls();

        let mut total_inserted_count: u64 = 0;
        for url in api_urls {
            // logger.append_var(&url);
            let reader = fetch_csv_reader(url).await?;
            // Copy
            let inserted_count = copy_from_stdin_binary(reader, &tx).await?;
            // logger.saved_rows(inserted_count);
            total_inserted_count += inserted_count;
        }
        logger.total_saved_rows(total_inserted_count);

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

// 기준 년도 ~ 현재 년도까지 API 생성
fn make_api_urls() -> Vec<String> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_BALANCE_SHEET_STATEMENT_GROWTH_URL").unwrap();
    let init_year = get_financial_statement_init_year(None);
    let years = get_years_from_init_year_to_now(init_year);

    make_fmp_urls_from_years(years.len() * 2, &api_key[..], &fmp_url[..], years)
}

async fn copy_from_stdin_binary(
    mut reader: Reader<BytesBufReader<Bytes>>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![
        CopyStreamColumn {
            column_name: String::from("id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("quarter"),
            column_type: Type::VARCHAR,
        },
    ]);
    let columns = ApiResponse::default().get_columns(additional_columns, None)?;

    let column_names = columns
        .iter()
        .map(|col| col.column_name.clone())
        .collect::<Vec<_>>();
    let column_types = columns
        .iter()
        .map(|col| col.column_type.clone())
        .collect::<Vec<_>>();
    let copy_sql = format!(
        "COPY {} ({}) FROM STDIN BINARY",
        TABLE_NAME,
        column_names.join(", ")
    );

    let mut inserted_count = 0;
    match tx.copy_in(copy_sql.as_str()).await {
        Ok(sink) => {
            let writer = BinaryCopyInWriter::new(sink, &column_types);
            pin_mut!(writer);

            let mut data_iter = reader.deserialize::<ApiResponse>();
            while let Some(record) = data_iter.next() {
                if let Ok(d) = record {
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(44);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    let quarter = convert_period_to_quarter(&d.period);
                    row.push(&quarter);

                    row.push(&d.symbol);
                    row.push(&d.base_date);
                    row.push(&d.period);
                    row.push(&d.growth_cash_and_cash_equivalents);
                    row.push(&d.growth_short_term_investments);
                    row.push(&d.growth_cash_and_short_term_investments);
                    row.push(&d.growth_net_receivables);
                    row.push(&d.growth_inventory);
                    row.push(&d.growth_other_current_assets);
                    row.push(&d.growth_total_current_assets);
                    row.push(&d.growth_property_plant_equipment_net);
                    row.push(&d.growth_goodwill);
                    row.push(&d.growth_intangible_assets);
                    row.push(&d.growth_goodwill_and_intangible_assets);
                    row.push(&d.growth_long_term_investments);
                    row.push(&d.growth_tax_assets);
                    row.push(&d.growth_other_non_current_assets);
                    row.push(&d.growth_total_non_current_assets);
                    row.push(&d.growth_other_assets);
                    row.push(&d.growth_total_assets);
                    row.push(&d.growth_account_payables);
                    row.push(&d.growth_short_term_debt);
                    row.push(&d.growth_tax_payables);
                    row.push(&d.growth_deferred_revenue);
                    row.push(&d.growth_other_current_liabilities);
                    row.push(&d.growth_total_current_liabilities);
                    row.push(&d.growth_long_term_debt);
                    row.push(&d.growth_deferred_revenue_non_current);
                    row.push(&d.growth_deferrred_tax_liabilities_non_current);
                    row.push(&d.growth_other_non_current_liabilities);
                    row.push(&d.growth_total_non_current_liabilities);
                    row.push(&d.growth_other_liabilities);
                    row.push(&d.growth_total_liabilities);
                    row.push(&d.growth_common_stock);
                    row.push(&d.growth_retained_earnings);
                    row.push(&d.growth_accumulated_other_comprehensive_income_loss);
                    row.push(&d.growth_othertotal_stockholders_equity);
                    row.push(&d.growth_total_stockholders_equity);
                    row.push(&d.growth_total_liabilities_and_stockholders_equity);
                    row.push(&d.growth_total_investments);
                    row.push(&d.growth_total_debt);
                    row.push(&d.growth_net_debt);

                    if let Err(e) = writer.as_mut().write(&row).await {
                        return Err(AppError::CopyWriter(e.into()));
                    }
                }
            }

            match writer.finish().await {
                Ok(len) => {
                    inserted_count += len;
                }
                Err(e) => return Err(AppError::CopyWriterFinish(e.into())),
            }
        }
        Err(e) => return Err(AppError::CopySink(e.into())),
    }

    Ok(inserted_count)
}

#[derive(Serialize, Deserialize, Debug, Reflect, Default)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    symbol: String,

    #[serde(alias = "date")]
    base_date: String,

    period: String,
    growth_cash_and_cash_equivalents: Option<f64>,
    growth_short_term_investments: Option<f64>,
    growth_cash_and_short_term_investments: Option<f64>,
    growth_net_receivables: Option<f64>,
    growth_inventory: Option<f64>,
    growth_other_current_assets: Option<f64>,
    growth_total_current_assets: Option<f64>,
    growth_property_plant_equipment_net: Option<f64>,
    growth_goodwill: Option<f64>,
    growth_intangible_assets: Option<f64>,
    growth_goodwill_and_intangible_assets: Option<f64>,
    growth_long_term_investments: Option<f64>,
    growth_tax_assets: Option<f64>,
    growth_other_non_current_assets: Option<f64>,
    growth_total_non_current_assets: Option<f64>,
    growth_other_assets: Option<f64>,
    growth_total_assets: Option<f64>,
    growth_account_payables: Option<f64>,
    growth_short_term_debt: Option<f64>,
    growth_tax_payables: Option<f64>,
    growth_deferred_revenue: Option<f64>,
    growth_other_current_liabilities: Option<f64>,
    growth_total_current_liabilities: Option<f64>,
    growth_long_term_debt: Option<f64>,
    growth_deferred_revenue_non_current: Option<f64>,
    growth_deferrred_tax_liabilities_non_current: Option<f64>,
    growth_other_non_current_liabilities: Option<f64>,
    growth_total_non_current_liabilities: Option<f64>,
    growth_other_liabilities: Option<f64>,
    growth_total_liabilities: Option<f64>,
    growth_common_stock: Option<f64>,
    growth_retained_earnings: Option<f64>,
    growth_accumulated_other_comprehensive_income_loss: Option<f64>,
    growth_othertotal_stockholders_equity: Option<f64>,
    growth_total_stockholders_equity: Option<f64>,
    growth_total_liabilities_and_stockholders_equity: Option<f64>,
    growth_total_investments: Option<f64>,
    growth_total_debt: Option<f64>,
    growth_net_debt: Option<f64>,
}

impl PgCopyStream for ApiResponse {}
