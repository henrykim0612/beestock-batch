use std::collections::HashMap;
use std::env;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::stocks_entity::get_stocks_without_etf;
use crate::error::AppError;
use crate::fmp::geographical_revenue::{get_date_and_len, get_latest_row};
use crate::helper::logger::DebugLogger;
use crate::http::fetch_iter_hashmap;

const TABLE_NAME: &str = "sales_revenues";

pub async fn update_sales_revenues() -> Result<(), AppError> {
    let logger = DebugLogger::new("Sales Revenues");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    // 종목 조회
    let stocks = get_stocks_without_etf(&tx, None, None).await?;

    // 0: annual, 1: quarter
    let api_urls_tp = make_api_tuples(stocks);

    let annual_results: HashMap<String, Vec<HashMap<String, HashMap<String, f64>>>> =
        fetch_iter_hashmap(api_urls_tp.0).await;
    let quarter_results: HashMap<String, Vec<HashMap<String, HashMap<String, f64>>>> =
        fetch_iter_hashmap(api_urls_tp.1).await;

    let new_entities = make_new_entities(annual_results, quarter_results);

    // Delete all
    let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
    logger.deleted_rows(deleted_count);

    // Copy
    let inserted_count = copy_from_stdin_binary(new_entities, &tx).await?;
    logger.saved_rows(inserted_count);

    // Transaction Commit
    if let Err(e) = tx.commit().await {
        return Err(AppError::TransactionCommit(e.into()));
    }

    logger.end();
    Ok(())
}

fn make_api_tuples(stocks: Vec<Row>) -> (Vec<(String, String)>, Vec<(String, String)>) {
    let api_key = env::var("FMP_API_KEY").unwrap();
    let fmp_annual_url = env::var("FMP_SALES_REVENUE_ANNUAL_URL").unwrap();
    let fmp_quarter_url = env::var("FMP_SALES_REVENUE_QUARTER_URL").unwrap();

    let mut annual_urls: Vec<(String, String)> = Vec::with_capacity(stocks.len());
    let mut quarter_urls: Vec<(String, String)> = Vec::with_capacity(stocks.len());

    stocks.into_iter().for_each(|row| {
        let symbol: String = row.get("symbol");
        annual_urls.push((
            symbol.clone(),
            format!("{fmp_annual_url}&symbol={symbol}&apikey={api_key}"),
        ));
        quarter_urls.push((
            symbol.clone(),
            format!("{fmp_quarter_url}&symbol={symbol}&apikey={api_key}"),
        ));
    });

    (annual_urls, quarter_urls)
}

fn make_new_entities(
    annual_results: HashMap<String, Vec<HashMap<String, HashMap<String, f64>>>>,
    quarter_results: HashMap<String, Vec<HashMap<String, HashMap<String, f64>>>>,
) -> Vec<Vec<NewEntity>> {
    let mut results: Vec<Vec<NewEntity>> =
        Vec::with_capacity(annual_results.len() + quarter_results.len());

    // 최신 날짜만 적재함
    for (symbol, quarter_values) in &quarter_results {
        if !quarter_values.is_empty() {
            let latest_quarter_row = get_latest_row(quarter_values);

            // Quarter Symbol 과 일치하는 Annual
            if let Some(annual) = annual_results.get(symbol) {
                let latest_annual_row = get_latest_row(annual);
                // 날짜를 비교하여 최신 판별
                let annual_info = get_date_and_len(&latest_annual_row);
                let quarter_info = get_date_and_len(&latest_quarter_row);
                if annual_info.is_some() && quarter_info.is_some() {
                    let annual_tp = annual_info.unwrap();
                    let quarter_tp = quarter_info.unwrap();
                    // 0 = date, 1 = geo length
                    if quarter_tp.0 > annual_tp.0 {
                        results.push(data_to_new_entities(&symbol[..], &latest_quarter_row));
                    } else if quarter_tp.0 == annual_tp.0 {
                        // 날짜가 같으면 개수로 판별(개수가 같다면 Quarter 기준으로)
                        if quarter_tp.1 >= annual_tp.1 {
                            results.push(data_to_new_entities(&symbol[..], &latest_quarter_row));
                        } else {
                            results.push(data_to_new_entities(&symbol[..], &latest_annual_row));
                        }
                    } else {
                        results.push(data_to_new_entities(&symbol[..], &latest_annual_row));
                    }
                }
            } else {
                // 없는 경우는 quarter 정보로
                results.push(data_to_new_entities(&symbol[..], &latest_quarter_row));
            }
        }
    }

    results
}

fn data_to_new_entities(
    symbol: &str,
    values: &HashMap<String, HashMap<String, f64>>,
) -> Vec<NewEntity> {
    let mut results = vec![];
    // values 에는 하나의 키 밖에 없음
    for (date, geo) in values {
        for (product, revenue) in geo {
            results.push(NewEntity {
                id: format!("{}", Uuid::new_v4()),
                symbol: symbol.to_string(),
                filling_date: date.clone(),
                product: product.clone(),
                revenue: *revenue,
            })
        }
    }
    results
}

// fn match_lv1_pattern(v: &Value) -> Option<&Value> {
//     if v.is_object() {
//         // 1순위: revenues
//         if let Some(pattern) = v.get("Revenues") {
//             return Some(pattern);
//         }
//         // 2순위: revenue from contract with customer
//         if let Some(pattern) = v.get("Revenue from Contract with Customer, Excluding Assessed Tax")
//         {
//             return Some(pattern);
//         }
//         // 3순위: revenue from contract with customer excluding assessed tax
//         if let Some(pattern) = v.get("Revenue from Contract with Customer Excluding Assessed Tax") {
//             return Some(pattern);
//         }
//     }
//
//     None
// }

// // 하위 레벨 끝까지 탐색하여 패턴을 찾음
// fn match_lv2_pattern(v: &Value, result: &mut (Value, u8), lv: u8) {
//     if v.is_object() {
//         let obj = v.as_object().unwrap();
//         for (key, value) in obj {
//             if key.eq("Product and Service") || key.eq("Product or Service") {
//                 if lv < result.1 {
//                     result.0 = value.clone();
//                     result.1 = lv;
//                 }
//             } else {
//                 match_lv2_pattern(value, result, lv + 1);
//             }
//         }
//     }
// }

// // 하위 레벨 끝까지 탐색하여 패턴을 찾음
// fn match_other_pattern(v: &Value, result: &mut (Value, u8), lv: u8) {
//     if v.is_object() {
//         let obj = v.as_object().unwrap();
//         // println!("{:#?}", obj);
//         for (key, value) in obj {
//             if key.eq("Segments") {
//                 if lv < result.1 {
//                     result.0 = value.clone();
//                     result.1 = lv;
//                 }
//             } else {
//                 match_other_pattern(value, result, lv + 1);
//             }
//         }
//     }
// }

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<Vec<NewEntity>>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    let columns = NewEntity::default().get_columns(None, None)?;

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
                if !data.is_empty() {
                    let mut data_iter = data.into_iter();
                    while let Some(d) = data_iter.next() {
                        let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(5);

                        row.push(&d.id);
                        row.push(&d.symbol);
                        row.push(&d.filling_date);
                        row.push(&d.product);
                        row.push(&d.revenue);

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

#[derive(Debug, Reflect, Default)]
struct NewEntity {
    id: String,
    symbol: String,
    filling_date: String,
    product: String,
    revenue: f64,
}

impl PgCopyStream for NewEntity {}
