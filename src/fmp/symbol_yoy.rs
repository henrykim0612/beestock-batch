use bevy_reflect::Reflect;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::cash_flow_statements_entity::get_fy_cash_flow_statements;
use crate::entity::delete_from;
use crate::entity::income_statements_entity::get_fy_income_statements;
use crate::entity::symbol_yoys_entity::{bulk_update_prices, PriceModificationPartial};
use crate::error::AppError;
use crate::helper::logger::DebugLogger;

const TASK_STEP: u8 = 21;
const TABLE_NAME: &str = "symbol_yoys";

pub async fn update_symbol_yoys(current_task_step: &mut u8) -> Result<(), AppError> {
    let logger = DebugLogger::new("Symbol YOYs");
    logger.start();

    if *current_task_step < TASK_STEP {
        let mut db_connector = DBConnector::build().await?;

        // Transaction
        let tx = db_connector.transaction().await?;

        // Delete all
        let deleted_count = delete_from(&tx, TABLE_NAME, None).await?;
        logger.deleted_rows(deleted_count);

        logger.start_task("Insert from income_statements");
        let new_entities = make_new_entities(&tx).await?;
        let inserted_count = copy_from_stdin_binary(new_entities, &tx).await?;
        logger.saved_rows(inserted_count);

        logger.start_task("Update from cash_flow_statements");
        let updated_count = update_yoys(&tx).await?;
        logger.saved_rows(updated_count);

        // Transaction Commit
        if let Err(e) = tx.commit().await {
            return Err(AppError::TransactionCommit(e.into()));
        }
        *current_task_step += 1;
    }

    logger.end();
    Ok(())
}

async fn make_new_entities(tx: &Transaction<'_>) -> Result<Vec<NewEntity>, AppError> {
    let fy_income_statements = get_fy_income_statements(&tx).await?;
    let mut new_entities: Vec<NewEntity> = Vec::with_capacity(fy_income_statements.len());

    let mut i = 0;
    for row in &fy_income_statements {
        let current_symbol: String = row.get("symbol");
        let current_calendar_year: i16 = row.get("calendar_year");
        let current_revenue: Option<f64> = row.get("revenue");
        let current_gross_profit: Option<f64> = row.get("gross_profit");
        let current_operating_income: Option<f64> = row.get("operating_income");
        let current_income_before_tax: Option<f64> = row.get("income_before_tax");
        let current_net_income: Option<f64> = row.get("net_income");
        let current_eps: Option<f64> = row.get("eps");
        let current_eps_diluted: Option<f64> = row.get("eps_diluted");
        let current_ebitda: Option<f64> = row.get("ebitda");

        // 다음 행(이전 년도)
        let next_row = if i == fy_income_statements.len() - 1 {
            &fy_income_statements[i]
        } else {
            &fy_income_statements[i + 1]
        };
        let next_symbol: String = next_row.get("symbol");
        let next_calendar_year: i16 = next_row.get("calendar_year");
        let next_revenue: Option<f64> = next_row.get("revenue");
        let next_gross_profit: Option<f64> = next_row.get("gross_profit");
        let next_operating_income: Option<f64> = next_row.get("operating_income");
        let next_income_before_tax: Option<f64> = next_row.get("income_before_tax");
        let next_net_income: Option<f64> = next_row.get("net_income");
        let next_eps: Option<f64> = next_row.get("eps");
        let next_eps_diluted: Option<f64> = next_row.get("eps_diluted");
        let next_ebitda: Option<f64> = next_row.get("ebitda");

        // 다음 행이 같은 종목이고 이전 년도라면 계산, 아니면 null
        if current_symbol.eq(&next_symbol) && current_calendar_year - 1 == next_calendar_year {
            new_entities.push(NewEntity {
                id: format!("{}", Uuid::new_v4()),
                symbol: current_symbol,
                year: current_calendar_year,
                revenue: calc_yoy(current_revenue, next_revenue),
                gross_profit: calc_yoy(current_gross_profit, next_gross_profit),
                operating_income: calc_yoy(current_operating_income, next_operating_income),
                income_before_tax: calc_yoy(current_income_before_tax, next_income_before_tax),
                net_income: calc_yoy(current_net_income, next_net_income),
                eps: calc_yoy(current_eps, next_eps),
                eps_diluted: calc_yoy(current_eps_diluted, next_eps_diluted),
                ebitda: calc_yoy(current_ebitda, next_ebitda),
            });
        } else {
            new_entities.push(NewEntity {
                id: format!("{}", Uuid::new_v4()),
                symbol: current_symbol,
                year: current_calendar_year,
                revenue: None,
                gross_profit: None,
                operating_income: None,
                income_before_tax: None,
                net_income: None,
                eps: None,
                eps_diluted: None,
                ebitda: None,
            });
        }

        i += 1;
    }

    Ok(new_entities)
}

fn calc_yoy(current: Option<f64>, prev: Option<f64>) -> Option<f64> {
    if current.is_none() || prev.is_none() {
        return None;
    }

    let current = Decimal::from_f64(current.unwrap()).unwrap();
    let next = Decimal::from_f64(prev.unwrap()).unwrap();
    if next.is_zero() {
        return None;
    }
    let result = (current - next) / next;
    result.to_f64()
}

// Binary Copy
async fn copy_from_stdin_binary(
    results: Vec<NewEntity>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
    if results.len() == 0 {
        return Ok(0);
    }
    // 추가적인 컬럼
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

            let mut data_iter = results.into_iter();
            while let Some(d) = data_iter.next() {
                let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(11);
                row.push(&d.id);
                row.push(&d.symbol);
                row.push(&d.year);
                row.push(&d.revenue);
                row.push(&d.gross_profit);
                row.push(&d.operating_income);
                row.push(&d.income_before_tax);
                row.push(&d.net_income);
                row.push(&d.eps);
                row.push(&d.eps_diluted);
                row.push(&d.ebitda);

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

async fn update_yoys(tx: &Transaction<'_>) -> Result<u64, AppError> {
    let fy_cash_flow_statements = get_fy_cash_flow_statements(&tx).await?;

    let mut update_entities = Vec::with_capacity(fy_cash_flow_statements.len());
    let mut i = 0;
    for row in &fy_cash_flow_statements {
        let current_symbol: String = row.get("symbol");
        let current_calendar_year: i16 = row.get("calendar_year");
        let current_operating_cash_flow: Option<f64> = row.get("operating_cash_flow");
        let current_free_cash_flow: Option<f64> = row.get("free_cash_flow");
        let current_dividends_paid: Option<f64> = row.get("dividends_paid");

        // 다음 행(이전 년도)
        let next_row = if i == fy_cash_flow_statements.len() - 1 {
            &fy_cash_flow_statements[i]
        } else {
            &fy_cash_flow_statements[i + 1]
        };
        let next_symbol: String = next_row.get("symbol");
        let next_calendar_year: i16 = next_row.get("calendar_year");
        let next_operating_cash_flow: Option<f64> = next_row.get("operating_cash_flow");
        let next_free_cash_flow: Option<f64> = next_row.get("free_cash_flow");
        let next_dividends_paid: Option<f64> = next_row.get("dividends_paid");

        // 다음 행이 같은 종목이고 이전 년도라면 계산, 아니면 null
        if current_symbol.eq(&next_symbol) && current_calendar_year - 1 == next_calendar_year {
            update_entities.push(PriceModificationPartial {
                symbol: current_symbol,
                year: current_calendar_year,
                operating_cash_flow: calc_yoy(
                    current_operating_cash_flow,
                    next_operating_cash_flow,
                ),
                free_cash_flow: calc_yoy(current_free_cash_flow, next_free_cash_flow),
                dividends_paid: calc_yoy(current_dividends_paid, next_dividends_paid),
            });
        } else {
            update_entities.push(PriceModificationPartial {
                symbol: current_symbol,
                year: current_calendar_year,
                operating_cash_flow: None,
                free_cash_flow: None,
                dividends_paid: None,
            })
        }

        i += 1;
    }

    let results = bulk_update_prices(&tx, update_entities).await?;

    Ok(results)
}

#[derive(Debug, Reflect, Default)]
struct NewEntity {
    id: String,
    symbol: String,
    year: i16,
    revenue: Option<f64>,
    gross_profit: Option<f64>,
    operating_income: Option<f64>,
    income_before_tax: Option<f64>,
    net_income: Option<f64>,
    eps: Option<f64>,
    eps_diluted: Option<f64>,
    ebitda: Option<f64>,
}

impl PgCopyStream for NewEntity {}
