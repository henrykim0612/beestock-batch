use std::env;

use deadpool_postgres::Transaction;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync};
use crate::entity::delete_from;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch;

const TASK_STEP: u8 = 1;
const TABLE_NAME: &str = "nyse_holidays";

pub async fn update_nyse_holidays_and_trading_hours(
    current_task_step: &mut u8,
) -> Result<(), AppError> {
    let logger = DebugLogger::new("NYSE holidays and trading hours");
    logger.start();

    if *current_task_step < TASK_STEP {
        let api_key = env::var("FMP_API_KEY").unwrap();
        let fmp_url = env::var("FMP_NYSE_HOLIDAYS_AND_TRADING_HOURS_URL").unwrap();

        // API Response
        let api_url = format!("{fmp_url}?apikey={api_key}");
        let response = fetch::<ApiResponse>(api_url).await?;

        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        let inserted_count = insert_entities(&tx, response).await?;
        logger.saved_rows(inserted_count);

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

async fn insert_entities(tx: &Transaction<'_>, response: ApiResponse) -> Result<u64, AppError> {
    // 저장
    let id = format!("{}", Uuid::new_v4());
    let stock_market_hours = json!(&response.stock_market_hours);
    let stock_market_holidays = json!(&response.stock_market_holidays);
    let values: Vec<&'_ DynToSqlSync> = vec![
        &id,
        &response.stock_exchange_name,
        &stock_market_hours,
        &stock_market_holidays,
        &response.is_the_stock_market_open,
        &response.is_the_euronext_market_open,
        &response.is_the_forex_market_open,
        &response.is_the_crypto_market_open,
    ];

    let query = "\
INSERT INTO nyse_holidays ( \
id, \
stock_exchange_name, \
stock_market_hours, \
stock_market_holidays,  \
is_the_stock_market_open,  \
is_the_euronext_market_open, \
is_the_forex_market_open, \
is_the_crypto_market_open \
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";

    match tx.execute(query, &values).await {
        Ok(result) => Ok(result),
        Err(e) => {
            return Err(AppError::SQLError(e.into()));
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct ApiResponse {
    stock_exchange_name: String,
    stock_market_hours: StockMarketHours,
    stock_market_holidays: Vec<StockMarketHoliday>,
    is_the_stock_market_open: bool,
    is_the_euronext_market_open: bool,
    is_the_forex_market_open: bool,
    is_the_crypto_market_open: bool,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct StockMarketHours {
    opening_hour: String,
    closing_hour: String,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct StockMarketHoliday {
    year: u16,

    #[serde(alias = "New Years Day")]
    new_years_day: Option<String>,

    #[serde(alias = "Martin Luther King, Jr. Day")]
    martin_luther_king_day: Option<String>,

    #[serde(alias = "Washington's Birthday")]
    washington_birth: Option<String>,

    #[serde(alias = "Good Friday")]
    good_friday: Option<String>,

    #[serde(alias = "Memorial Day")]
    memorial_day: Option<String>,

    #[serde(alias = "Juneteenth National Independence Day")]
    juneteenth_day: Option<String>,

    #[serde(alias = "Independence Day")]
    independence_day: Option<String>,

    #[serde(alias = "Labor Day")]
    labor_day: Option<String>,

    #[serde(alias = "Thanksgiving Day")]
    thanksgiving_day: Option<String>,

    #[serde(alias = "Christmas")]
    christmas: Option<String>,
}
