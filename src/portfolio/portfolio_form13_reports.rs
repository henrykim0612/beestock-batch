use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use serde::{Deserialize, Serialize};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::database::{CopyStreamColumn, DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::date::convert_date_to_quarter;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter_tuple;
use crate::portfolio::PortfolioHoldingsSummaryPiece;

const TABLE_NAME: &str = "form13_reports";

pub async fn update_portfolio_form13_reports(
    portfolio_holdings_summary_pieces: &Vec<PortfolioHoldingsSummaryPiece>,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("Portfolio Form13 Reports");
    logger.start();

    let api_tuples = make_api_tuples(&portfolio_holdings_summary_pieces);

    // API Response
    let results: Vec<(String, Vec<ApiResponse>)> = fetch_iter_tuple(api_tuples).await;

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    // Delete all
    let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
    logger.deleted_rows(deleted_count);

    // Copy
    let inserted_count = copy_from_stdin_binary(results, &tx).await?;
    logger.saved_rows(inserted_count);

    // Transaction Commit
    if let Err(e) = tx.commit().await {
        return Err(AppError::TransactionCommit(e.into()));
    }

    logger.end();
    Ok(())
}

fn make_api_tuples(summary_pieces: &Vec<PortfolioHoldingsSummaryPiece>) -> Vec<(String, String)> {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_url = env::var("FMP_SEC_FINAL_LINK_URL").unwrap();

    summary_pieces
        .iter()
        .map(|row| {
            let cik = &row.cik;
            let base_date = &row.base_date;
            (
                row.portfolio_id.clone(),
                format!("{fmp_url}/{cik}?date={base_date}&apikey={api_key}"),
            )
        })
        .collect::<Vec<_>>()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<(String, Vec<ApiResponse>)>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    // 추가적인 컬럼
    let additional_columns = Some(vec![
        CopyStreamColumn {
            column_name: String::from("id"),
            column_type: Type::VARCHAR,
        },
        CopyStreamColumn {
            column_name: String::from("portfolio_id"),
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

            let mut result_iter = results.into_iter();
            while let Some(data) = result_iter.next() {
                if !data.1.is_empty() {
                    let mut data_iter = data.1.into_iter();
                    // API 당 ticker 별로 데이터가 있는데, 모두 링크는 같으므로 하나만 저장
                    if let Some(d) = data_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(6);

                        let id = format!("{}", Uuid::new_v4());
                        row.push(&id);

                        // tuple.0 = portfolio_id
                        row.push(&data.0);

                        // 분기
                        let quarter = convert_date_to_quarter(&d.base_date);
                        row.push(&quarter);

                        row.push(&d.cik);
                        row.push(&d.base_date);
                        row.push(&d.link);
                        row.push(&d.final_link);

                        if let Err(e) = writer.as_mut().write(&row).await {
                            return Err(AppError::CopyWriter(e.into()));
                        }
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
    cik: String,

    #[serde(alias = "date")]
    base_date: String,

    link: Option<String>,
    final_link: Option<String>,
    // "fillingDate": "2020-08-14",
    // "acceptedDate": "2020-08-14 16:01:47",
    // "cusip": "693475105",
    // "tickercusip": "PNC",
    // "nameOfIssuer": "PNC FINL SVCS GROUP INC",
    // "shares": 5350586,
    // "titleOfClass": "COM",
    // "value": 562935000,
}

impl PgCopyStream for ApiResponse {}
