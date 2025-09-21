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
};
use crate::helper::logger::DebugLogger;
use crate::http::fetch_csv_reader;

const TASK_STEP: u8 = 11;
const TABLE_NAME: &str = "balance_sheets";

pub async fn update_balance_sheets(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Balance Sheets");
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
    let fmp_url = env::var("FMP_BALANCE_SHEET_URL").unwrap();
    let init_year = get_financial_statement_init_year(None);
    let years = get_years_from_init_year_to_now(init_year);

    let mut api_urls = Vec::with_capacity(years.len() * 2);
    years.into_iter().for_each(|year| {
        api_urls.push(format!(
            "{}?apikey={}&year={}&period=annual",
            fmp_url, api_key, year
        ));
        api_urls.push(format!(
            "{}?apikey={}&year={}&period=quarter",
            fmp_url, api_key, year
        ));
    });

    api_urls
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
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(51);

                    let id = format!("{}", Uuid::new_v4());
                    row.push(&id);

                    let quarter = convert_period_to_quarter(&d.period);
                    row.push(&quarter);

                    row.push(&d.symbol);
                    row.push(&d.base_date);
                    row.push(&d.reported_currency);
                    row.push(&d.cik);
                    row.push(&d.filling_date);
                    row.push(&d.accepted_date);
                    row.push(&d.calendar_year);
                    row.push(&d.period);
                    row.push(&d.cash_and_cash_equivalents);
                    row.push(&d.short_term_investments);
                    row.push(&d.cash_and_short_term_investments);
                    row.push(&d.net_receivables);
                    row.push(&d.inventory);
                    row.push(&d.other_current_assets);
                    row.push(&d.total_current_assets);
                    row.push(&d.property_plant_equipment_net);
                    row.push(&d.goodwill);
                    row.push(&d.intangible_assets);
                    row.push(&d.goodwill_and_intangible_assets);
                    row.push(&d.long_term_investments);
                    row.push(&d.tax_assets);
                    row.push(&d.other_non_current_assets);
                    row.push(&d.total_non_current_assets);
                    row.push(&d.other_assets);
                    row.push(&d.total_assets);
                    row.push(&d.account_payables);
                    row.push(&d.short_term_debt);
                    row.push(&d.tax_payables);
                    row.push(&d.deferred_revenue);
                    row.push(&d.other_current_liabilities);
                    row.push(&d.total_current_liabilities);
                    row.push(&d.long_term_debt);
                    row.push(&d.deferred_revenue_non_current);
                    row.push(&d.deferrred_tax_liabilities_non_current);
                    row.push(&d.other_non_current_liabilities);
                    row.push(&d.total_non_current_liabilities);
                    row.push(&d.other_liabilities);
                    row.push(&d.total_liabilities);
                    row.push(&d.common_stock);
                    row.push(&d.retained_earnings);
                    row.push(&d.accumulated_other_comprehensive_income_loss);
                    row.push(&d.othertotal_stockholders_equity);
                    row.push(&d.total_stockholders_equity);
                    row.push(&d.total_liabilities_and_stockholders_equity);
                    row.push(&d.total_investments);
                    row.push(&d.total_debt);
                    row.push(&d.net_debt);
                    row.push(&d.link);
                    row.push(&d.final_link);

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

    reported_currency: Option<String>,
    cik: Option<String>,
    filling_date: Option<String>,
    accepted_date: Option<String>,
    calendar_year: i16,
    period: String,
    cash_and_cash_equivalents: Option<f64>,
    short_term_investments: Option<f64>,
    cash_and_short_term_investments: Option<f64>,
    net_receivables: Option<f64>,
    inventory: Option<f64>,
    other_current_assets: Option<f64>,
    total_current_assets: Option<f64>,
    property_plant_equipment_net: Option<f64>,
    goodwill: Option<f64>,
    intangible_assets: Option<f64>,
    goodwill_and_intangible_assets: Option<f64>,
    long_term_investments: Option<f64>,
    tax_assets: Option<f64>,
    other_non_current_assets: Option<f64>,
    total_non_current_assets: Option<f64>,
    other_assets: Option<f64>,
    total_assets: Option<f64>,
    account_payables: Option<f64>,
    short_term_debt: Option<f64>,
    tax_payables: Option<f64>,
    deferred_revenue: Option<f64>,
    other_current_liabilities: Option<f64>,
    total_current_liabilities: Option<f64>,
    long_term_debt: Option<f64>,
    deferred_revenue_non_current: Option<f64>,
    deferrred_tax_liabilities_non_current: Option<f64>,
    other_non_current_liabilities: Option<f64>,
    total_non_current_liabilities: Option<f64>,
    other_liabilities: Option<f64>,
    total_liabilities: Option<f64>,
    common_stock: Option<f64>,
    retained_earnings: Option<f64>,
    accumulated_other_comprehensive_income_loss: Option<f64>,
    othertotal_stockholders_equity: Option<f64>,
    total_stockholders_equity: Option<f64>,
    total_liabilities_and_stockholders_equity: Option<f64>,
    total_investments: Option<f64>,
    total_debt: Option<f64>,
    net_debt: Option<f64>,
    link: Option<String>,
    final_link: Option<String>,
}

impl PgCopyStream for ApiResponse {}
