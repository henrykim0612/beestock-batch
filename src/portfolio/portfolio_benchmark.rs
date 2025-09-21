use std::collections::HashMap;

use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::historical_stock_dividends_entity::get_historical_stock_dividends;
use crate::entity::portfolio_holdings_compositions_entity::get_portfolio_total_prices;
use crate::entity::portfolios_entity::get_all_quarter_compositions;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;

const TABLE_NAME: &str = "portfolio_benchmarks";

pub async fn update_portfolio_benchmarks() -> Result<(), AppError> {
    let logger = DebugLogger::new("Portfolio Benchmarks");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let tx = db_connector.transaction().await?;

    let total_prices = get_portfolio_total_prices(&tx).await?;

    let portfolio_summary_groups = make_summary_groups(total_prices);
    if portfolio_summary_groups.is_empty() {
        return Err(AppError::EmptyTableRow("benchmark_prices".into()));
    }

    let new_entities = make_entities(&tx, portfolio_summary_groups).await?;

    // Delete all
    let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
    logger.deleted_rows(deleted_count);

    let inserted_count = copy_from_stdin_binary(new_entities, &tx).await?;
    logger.saved_rows(inserted_count);

    // Transaction Commit
    if let Err(e) = tx.commit().await {
        return Err(AppError::TransactionCommit(e.into()));
    }

    logger.end();
    Ok(())
}

#[derive(Debug)]
struct PriceGroup {
    portfolio_id: String,
    benchmark_init_quarter: Option<String>,
    summaries: Vec<PriceSummary>,
}

#[derive(Debug)]
struct PriceSummary {
    portfolio_id: String,
    quarter: String,
    total_market_price: Decimal,
    total_ps_amount: Decimal,
}

fn make_summary_groups(rows: Vec<Row>) -> Vec<PriceGroup> {
    rows.into_iter()
        .fold(vec![], |mut acc: Vec<PriceGroup>, x| {
            let id: String = x.get("id");
            let quarter: String = x.get("quarter");
            let benchmark_init_quarter: Option<String> = x.get("benchmark_init_quarter");

            let total_market_price: f64 = x.get("total_market_price");
            let total_market_price = Decimal::from_f64(total_market_price).unwrap();

            let total_ps_amount: f64 = x.get("total_ps_amount");
            let total_ps_amount = Decimal::from_f64(total_ps_amount).unwrap();

            let found = acc
                .iter_mut()
                .find(|group| id.eq(group.portfolio_id.as_str()));
            if let Some(group) = found {
                group.summaries.push(PriceSummary {
                    portfolio_id: id,
                    quarter,
                    total_market_price,
                    total_ps_amount,
                });
                acc
            } else {
                acc.push(PriceGroup {
                    portfolio_id: id.clone(),
                    benchmark_init_quarter,
                    summaries: vec![PriceSummary {
                        portfolio_id: id,
                        quarter,
                        total_market_price,
                        total_ps_amount,
                    }],
                });
                acc
            }
        })
}

struct CalcBenchmark {
    id: String,
    portfolio_id: String,
    quarter: String,
    ear_rate: Decimal,
    // 보정값 들어간 화면에 보여질 시간가중 수익률
    origin_ear_rate: Decimal, // 보정값 들어가기 전
}

async fn make_entities(
    tx: &Transaction<'_>,
    price_groups: Vec<PriceGroup>,
) -> Result<Vec<NewEntity>, AppError> {
    let mut new_entities = vec![];

    let historical_stock_dividends_hash_map = historical_stock_dividend_hash_map(&tx).await?;
    let portfolio_composition_hash_map = portfolio_composition_hash_map(&tx).await?;

    if !historical_stock_dividends_hash_map.is_empty() && !portfolio_composition_hash_map.is_empty()
    {
        for group in price_groups {
            // 포트가 소유한 모든 종목 정보 필터링
            let owned_compositions = portfolio_composition_hash_map.get(&group.portfolio_id);

            // 시작점 변경이 있다면 필터링된 Summaries 로 변경
            let summaries = if group.benchmark_init_quarter.is_some() {
                let init_quarter = group.benchmark_init_quarter.unwrap();
                group
                    .summaries
                    .into_iter()
                    .filter(|s| s.quarter >= init_quarter)
                    .collect()
            } else {
                group.summaries
            };

            // 벤치마크 계산
            let mut i = 0;
            let mut units = vec![];
            for summary in &summaries {
                if units.is_empty() {
                    // 처음은 결과값이 1
                    units.push(CalcBenchmark {
                        id: format!("{}", Uuid::new_v4()),
                        portfolio_id: summary.portfolio_id.clone(),
                        origin_ear_rate: dec!(0),
                        ear_rate: dec!(1),
                        quarter: summary.quarter.clone(),
                    });
                } else {
                    if summary.total_market_price.is_zero() {
                        units.clear();
                    } else {
                        let current_total_market_price = summary.total_market_price;
                        let current_total_ps_amount = summary.total_ps_amount;
                        let prev_total_market_price = summaries[i - 1].total_market_price;
                        // 직전 보정 들어가기 전 시간가중수익률
                        let prev_ear_rate = units.last().unwrap().origin_ear_rate;

                        // 포트폴리오가 소유한 현재 분기의 종목 정보
                        let current_quarter_compositions =
                            if let Some(compositions) = owned_compositions {
                                compositions
                                    .iter()
                                    .filter(|&c| c.quarter.eq(&summary.quarter))
                                    .collect()
                            } else {
                                vec![]
                            };

                        // 현재 분기에 배당된 종목 정보
                        let current_quarter_stock_dividends =
                            historical_stock_dividends_hash_map.get(&summary.quarter);
                        let current_quarter_total_dividend_tax =
                            if let Some(stock_dividends) = current_quarter_stock_dividends {
                                // 해당 분기의 총 배당 소득세 계산
                                stock_dividends.iter().fold(
                                    Decimal::from_f64(0_f64).unwrap(),
                                    |acc, d| {
                                        let found = current_quarter_compositions
                                            .iter()
                                            .find(|&c| c.symbol.eq(&d.symbol));
                                        if found.is_none() {
                                            acc
                                        } else {
                                            // 배당 소득세
                                            let tax = dec!(0.0846);
                                            let shares =
                                                Decimal::from_f64(found.unwrap().shares).unwrap();
                                            let dividend = Decimal::from_f64(d.dividend).unwrap();
                                            acc + (shares * dividend * tax)
                                        }
                                    },
                                )
                            } else {
                                dec!(0)
                            };

                        // 시간가중수익률 = (이전 시간가중수익률 / 100 + 1) * (현재 분기 시가평가액 / (이전분기 시가평가액 + (현재 입출금매수매도금액 - 총 배당소득))) - 1 * 100
                        let one = dec!(1);
                        let hundred = dec!(100);
                        let origin_ear_rate = (((prev_ear_rate / hundred + one)
                            * (current_total_market_price
                                / (prev_total_market_price
                                    + (current_total_ps_amount
                                        - current_quarter_total_dividend_tax)))
                            - one)
                            * hundred)
                            .round_dp(2);

                        // 보정 시간가중수익률 = (이전 시간가중수익률 / 100 + 1) * (현재 분기 시가평가액 / (이전분기 시가평가액 + (현재 입출금매수매도금액 - 총 배당소득)))
                        let ear_rate = ((prev_ear_rate / hundred + one)
                            * (current_total_market_price
                                / (prev_total_market_price
                                    + (current_total_ps_amount
                                        - current_quarter_total_dividend_tax))))
                            .round_dp(2);

                        units.push(CalcBenchmark {
                            id: format!("{}", Uuid::new_v4()),
                            portfolio_id: summary.portfolio_id.clone(),
                            origin_ear_rate,
                            ear_rate,
                            quarter: summary.quarter.clone(),
                        });
                    }
                }

                i += 1;
            }
            // Concat
            let mut entities = units
                .iter()
                .map(|unit| {
                    let CalcBenchmark {
                        id,
                        portfolio_id,
                        quarter,
                        ear_rate,
                        ..
                    } = unit;
                    NewEntity {
                        id: id.clone(),
                        portfolio_id: portfolio_id.clone(),
                        quarter: quarter.clone(),
                        ear_rate: ear_rate.to_f64().unwrap(),
                    }
                })
                .collect::<Vec<_>>();
            new_entities.append(&mut entities);
        }
    }

    Ok(new_entities)
}

#[derive(Debug)]
struct StockDividend {
    symbol: String,
    dividend: f64,
}
async fn historical_stock_dividend_hash_map(
    tx: &Transaction<'_>,
) -> Result<HashMap<String, Vec<StockDividend>>, AppError> {
    let all_historical_stock_dividends =
        get_historical_stock_dividends(&tx, None, Some("AND dividend IS NOT NULL")).await?;
    if all_historical_stock_dividends.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(all_historical_stock_dividends
        .into_iter()
        .fold(HashMap::new(), |mut acc, row| {
            let symbol: String = row.get("symbol");
            let quarter: String = row.get("quarter");
            let dividend: f64 = row.get("dividend");

            let hash_map = acc.entry(quarter).or_insert(vec![]);
            hash_map.push(StockDividend { symbol, dividend });
            acc
        }))
}

struct PortfolioComposition {
    symbol: String,
    shares: f64,
    quarter: String,
}
async fn portfolio_composition_hash_map(
    tx: &Transaction<'_>,
) -> Result<HashMap<String, Vec<PortfolioComposition>>, AppError> {
    let all_quarter_compositions = get_all_quarter_compositions(&tx).await?;
    if all_quarter_compositions.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(all_quarter_compositions
        .into_iter()
        .fold(HashMap::new(), |mut acc, row| {
            let portfolio_id: String = row.get("id");
            let symbol: String = row.get("symbol");
            let shares: f64 = row.get("shares");
            let quarter: String = row.get("quarter");

            let hash_map = acc.entry(portfolio_id).or_insert(vec![]);
            hash_map.push(PortfolioComposition {
                symbol,
                quarter,
                shares,
            });
            acc
        }))
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<NewEntity>,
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
            while let Some(d) = result_iter.next() {
                let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(4);
                row.push(&d.id);
                row.push(&d.portfolio_id);
                row.push(&d.quarter);
                row.push(&d.ear_rate);

                if let Err(e) = writer.as_mut().write(&row).await {
                    return Err(AppError::CopyWriter(e.into()));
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
    portfolio_id: String,
    quarter: String,
    ear_rate: f64,
}

impl PgCopyStream for NewEntity {}
