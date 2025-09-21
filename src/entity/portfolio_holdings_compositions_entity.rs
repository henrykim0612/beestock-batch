use deadpool_postgres::Transaction;
use futures::future::try_join_all;
use log::info;
use tokio_postgres::{Row, Statement};

use crate::database::{tx_execute, tx_statement, DBConnector};
use crate::error::AppError;
use crate::helper::format::{to_sql_string, to_sql_string_from_f64};
use crate::helper::logger::DebugLogger;
use crate::UPDATE_CHUNK_SIZE;

pub async fn get_calculating_composition_rows(tx: &Transaction<'_>) -> Result<Vec<Row>, AppError> {
    let sql = "\
SELECT 
    pf.id AS pf_id, 
    phs.quarter, 
    phc.id AS phc_id, 
    phc.symbol, 
    phc.shares, 
    phc.market_value, 
    phc.is_sold_out 
FROM portfolios pf 
INNER JOIN portfolio_holdings_summaries phs 
    ON pf.id = phs.portfolio_id 
INNER JOIN portfolio_holdings_compositions phc 
    ON phs.id = phc.portfolio_holdings_summary_id 
    AND LOWER(PHC.put_call_share) = 'share'
ORDER BY 1, 2 
";

    let results = tx.query(sql, &[]).await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("평단가, 매수매도금액, 평균매수가 계산 데이터 없음");
                Err(AppError::EmptyTableRow(String::from(
                    "portfolios, portfolio_holdings_summaries, portfolio_holdings_compositions, ",
                )))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub struct PriceModificationPartial {
    pub id: String,
    pub shares_change: f64,
    pub avg_unit_price: f64,
    pub avg_purchase: f64,
    pub ps_amount: f64,
}

pub async fn get_portfolio_total_prices(tx: &Transaction<'_>) -> Result<Vec<Row>, AppError> {
    // 포트폴리오, 분기 순서로 데이터를 조회
    // 최근 분기는 현재가를 사용하여 계산되기 때문에 제외
    let sql = "\
SELECT 
    pf.id, 
    phs.quarter,
    pf.benchmark_init_quarter, 
    SUM(phc.market_price) AS total_market_price, 
    SUM(phc.ps_amount) AS total_ps_amount 
FROM portfolios pf 
INNER JOIN portfolio_holdings_summaries phs 
    ON pf.id = phs.portfolio_id 
    AND phs.is_daily = 0::bit 
INNER JOIN portfolio_holdings_compositions phc 
    ON phs.id = phc.portfolio_holdings_summary_id 
GROUP BY 1, 2, 3 
ORDER BY 1, 2 
";

    let results = tx.query(sql, &[]).await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("포트폴리오 벤치마크 생성 데이터 없음");
                Err(AppError::EmptyTableRow(String::from(
                    "portfolios, portfolio_holdings_summaries, portfolio_holdings_compositions, ",
                )))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn get_quarter_symbols_statement(tx: &Transaction<'_>) -> Result<Statement, AppError> {
    let sql = "\
SELECT
    pf.id,
    phs.quarter,
    phc.symbol,
    phc.shares
FROM portfolios pf
INNER JOIN portfolio_holdings_summaries phs
    ON pf.id = phs.portfolio_id
    AND pf.id = $1
    AND phs.quarter = $2
INNER JOIN portfolio_holdings_compositions phc
    ON phs.id = phc.portfolio_holdings_summary_id
";

    let stmt = tx.prepare(sql).await;

    match stmt {
        Ok(stmt) => Ok(stmt),
        Err(e) => {
            return Err(AppError::PreparedCashedError(e.into()));
        }
    }
}

pub async fn get_current_quarter_symbols(
    tx: &Transaction<'_>,
    stmt: &Statement,
    portfolio_id: &str,
    quarter: &str,
) -> Result<Vec<Row>, AppError> {
    let results = tx.query(stmt, &[&portfolio_id, &quarter]).await;

    match results {
        Ok(rows) => {
            if rows.len() == 0 {
                info!("분기의 심볼 데이터 없음");
                Err(AppError::EmptyTableRow(String::from(
                    "portfolios, portfolio_holdings_summaries, portfolio_holdings_compositions, ",
                )))
            } else {
                Ok(rows)
            }
        }
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}

pub async fn bulk_update_prices(
    tx: &Transaction<'_>,
    mut update_entities: Vec<PriceModificationPartial>,
) -> Result<u64, AppError> {
    let remainder = update_entities.len() % *UPDATE_CHUNK_SIZE;
    let quotient = update_entities.len() as f64 / *UPDATE_CHUNK_SIZE as f64;
    let quotient = quotient.ceil() as i32;

    // 쿼리 생성
    let queries = (0..quotient)
        .into_iter()
        .map(|chunk_idx| {
            let range = if chunk_idx == quotient - 1 {
                remainder
            } else {
                *UPDATE_CHUNK_SIZE
            };
            let values_sqls = update_entities
                .drain(..range)
                .into_iter()
                .map(|entity| {
                    let PriceModificationPartial {
                        id,
                        shares_change,
                        avg_unit_price,
                        avg_purchase,
                        ps_amount,
                    } = entity;

                    format!(
                        "({}, {}, {}, {}, {})",
                        to_sql_string(id),
                        to_sql_string_from_f64(shares_change),
                        to_sql_string_from_f64(avg_unit_price),
                        to_sql_string_from_f64(avg_purchase),
                        to_sql_string_from_f64(ps_amount),
                    )
                })
                .collect::<Vec<_>>();

            make_price_update_sql(values_sqls)
        })
        .collect::<Vec<_>>();

    let stmts = try_join_all::<Vec<_>>(
        queries
            .iter()
            .map(|sql| tx_statement(tx, sql))
            .collect::<Vec<_>>(),
    )
    .await?;
    let results = try_join_all(stmts.iter().map(|stmt| tx_execute(tx, stmt, &[]))).await?;
    let results = results.into_iter().sum::<u64>();

    Ok(results)
}

fn make_price_update_sql(sql_values: Vec<String>) -> String {
    format!(
        "\
UPDATE portfolio_holdings_compositions AS t1
SET shares_change  = t2.shares_change,
    avg_unit_price = t2.avg_unit_price,
    avg_purchase   = t2.avg_purchase,
    ps_amount      = t2.ps_amount,
    updated_at     = CURRENT_TIMESTAMP
FROM (
    VALUES {}
) AS t2 (
    id, shares_change, avg_unit_price, avg_purchase, ps_amount
)
WHERE t1.id = t2.id
",
        sql_values.join(",")
    )
}

async fn current_quarter_market_price_update_statement(
    tx: &Transaction<'_>,
) -> Result<Statement, AppError> {
    let sql = "\
UPDATE portfolio_holdings_compositions AS phc 
SET market_price = COALESCE(ROUND(sp.latest_price::numeric * phc.shares::numeric, 0), 0) 
FROM stock_prices AS sp 
WHERE phc.symbol = sp.symbol 
    AND phc.shares != 0 
    AND EXISTS (SELECT a.id 
FROM portfolio_holdings_summaries a 
    INNER JOIN portfolios b 
        ON a.portfolio_id = b.id 
    WHERE a.is_daily = 1::bit 
        AND a.id = phc.portfolio_holdings_summary_id) 
";

    let stmt = tx.prepare(sql).await;

    match stmt {
        Ok(stmt) => Ok(stmt),
        Err(e) => {
            return Err(AppError::PreparedCashedError(e.into()));
        }
    }
}

// 포트폴리오 최근 분기 시가평가액 계산
pub async fn update_current_quarter_market_prices() -> Result<(), AppError> {
    let logger = DebugLogger::new("포트폴리오 최근 분기 시가평가액 계산");
    logger.start();

    let db_connector = DBConnector::build().await?;
    let sql = "\
UPDATE portfolio_holdings_compositions AS phc 
SET market_price = COALESCE(ROUND(sp.latest_price::numeric * phc.shares::numeric, 0), 0) 
FROM stock_prices AS sp 
WHERE phc.symbol = sp.symbol 
    AND phc.shares != 0 
    AND EXISTS (SELECT a.id 
        FROM portfolio_holdings_summaries a 
        INNER JOIN portfolios b 
            ON a.portfolio_id = b.id 
        WHERE a.is_daily = 1::bit 
            AND a.id = phc.portfolio_holdings_summary_id
    )";

    let results = db_connector.execute(sql, &[]).await?;
    logger.saved_rows(results);

    logger.end();
    Ok(())
}
