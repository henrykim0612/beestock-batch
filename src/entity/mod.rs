use deadpool_postgres::Transaction;

use crate::error::AppError;

pub mod cash_flow_statements_entity;
pub mod earning_call_transcripts_entity;
pub mod historical_market_capitalization_entity;
pub mod historical_stock_dividends_entity;
pub mod income_statements_entity;
pub mod ipo_calendars_entity;
pub mod news_languages_entity;
pub mod peer_group_market_capitalization_entity;
pub mod portfolio_holdings_compositions_entity;
pub mod portfolio_holdings_summaries_entity;
pub mod portfolios_entity;
pub mod stocks_entity;
pub mod symbol_yoys_entity;

pub async fn delete_from(
    tx: &Transaction<'_>,
    table_name: &str,
    conditions: Option<&str>,
) -> Result<u64, AppError> {
    let result = tx
        .execute(
            format!(
                "DELETE FROM {table_name} WHERE 1=1 {}",
                conditions.unwrap_or("")
            )
            .as_str(),
            &[],
        )
        .await;
    match result {
        Ok(count) => Ok(count),
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
