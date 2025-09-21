extern crate dotenv;

use std::env;

use bevy_reflect::Struct as BevyStruct;
use deadpool_postgres::{
    Config, ManagerConfig, Object, Pool, RecyclingMethod, Runtime, Transaction,
};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::IsolationLevel::ReadCommitted;
use tokio_postgres::{NoTls, Row, Statement};

use crate::error::AppError;
use crate::mail::send_error_email;
use crate::POOL;

pub type DynToSqlSync = (dyn ToSql + Sync);

pub trait PgCopyStream: BevyStruct {
    fn get_columns(
        &self,
        additional_columns: Option<Vec<CopyStreamColumn>>,
        ignored_column_indices: Option<Vec<usize>>,
    ) -> Result<Vec<CopyStreamColumn>, AppError> {
        let mut columns: Vec<CopyStreamColumn> = if let Some(columns) = additional_columns {
            Vec::from(columns)
        } else {
            vec![]
        };

        let ignored_column_indices = ignored_column_indices.unwrap_or(vec![]);

        for (i, _) in self.iter_fields().enumerate() {
            let field_name = self.name_at(i).unwrap();
            let type_name = self.field_at(i).unwrap().reflect_type_path();

            if let Some(pg_type) = self.get_pg_type(type_name) {
                if !ignored_column_indices.contains(&i) {
                    columns.push(CopyStreamColumn {
                        column_name: String::from(field_name),
                        column_type: pg_type,
                    });
                }
            } else {
                return Err(AppError::UnknownPgType(
                    field_name.to_string(),
                    type_name.to_string(),
                ));
            };
        }

        Ok(columns)
    }

    fn get_pg_type(&self, type_name: &str) -> Option<Type> {
        let rust_types = [
            MatchType {
                rust: "i16",
                pg: Type::INT2, // smallint
            },
            MatchType {
                rust: "i32",
                pg: Type::INT4, // integer
            },
            MatchType {
                rust: "i64",
                pg: Type::INT8, // bigint
            },
            MatchType {
                rust: "f32",
                pg: Type::FLOAT4, // presicion
            },
            MatchType {
                rust: "f64",
                pg: Type::FLOAT8, // double precision
            },
            MatchType {
                rust: "String",
                pg: Type::VARCHAR,
            },
            MatchType {
                rust: "char",
                pg: Type::CHAR,
            },
            MatchType {
                rust: "bool",
                pg: Type::BOOL,
            },
        ];
        let mut pg_type = None;
        for tp in rust_types {
            if type_name.contains(tp.rust) {
                pg_type = Some(tp.pg);
                break;
            }
        }
        pg_type
    }
}

struct MatchType<'a> {
    rust: &'a str,
    pg: Type,
}

// 커넥션 풀 생성
pub fn create_connection_pool() -> Result<Pool, AppError> {
    let mut cfg = Config::new();
    cfg.host = Some(env::var("DB_HOST").unwrap());
    cfg.port = Some(env::var("DB_PORT").unwrap().parse().unwrap());
    cfg.dbname = Some(env::var("DB_NAME").unwrap());
    cfg.user = Some(env::var("DB_USERNAME").unwrap());
    cfg.password = Some(env::var("DB_USER_PASSWORD").unwrap());
    cfg.manager = Some(ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    });
    let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls);
    match pool {
        Ok(pool) => Ok(pool),
        Err(e) => {
            send_error_email(&e, None);
            return Err(AppError::PoolCreationError(e.into()));
        }
    }
}

#[derive(Debug, Clone)]
pub struct CopyStreamColumn {
    pub column_name: String,
    pub column_type: Type,
}

pub struct DBConnector {
    client: Object,
}

impl DBConnector {
    pub async fn build() -> Result<Self, AppError> {
        let client = POOL.get().await;
        match client {
            Ok(client) => Ok(Self { client }),
            Err(e) => {
                send_error_email(&e, None);
                return Err(AppError::ClientError(e.into()));
            }
        }
    }

    pub async fn transaction(&mut self) -> Result<Transaction, AppError> {
        match self
            .client
            .build_transaction()
            .isolation_level(ReadCommitted)
            .start()
            .await
        {
            Ok(tran) => Ok(tran),
            Err(e) => Err(AppError::TransactionCreation(e.into())),
        }
    }

    pub async fn query(&self, query: &str, params: &[&DynToSqlSync]) -> Result<Vec<Row>, AppError> {
        let stmt = self.client.prepare_cached(query).await;
        match stmt {
            Ok(stmt) => {
                let result = self.client.query(&stmt, params).await;
                match result {
                    Ok(result) => Ok(result),
                    Err(e) => {
                        return Err(AppError::SQLError(e.into()));
                    }
                }
            }
            Err(e) => {
                return Err(AppError::PreparedCashedError(e.into()));
            }
        }
    }

    pub async fn query_one(&self, query: &str, params: &[&DynToSqlSync]) -> Result<Row, AppError> {
        let stmt = self.client.prepare_cached(query).await;
        match stmt {
            Ok(stmt) => {
                let result = self.client.query_one(&stmt, params).await;
                match result {
                    Ok(result) => Ok(result),
                    Err(e) => {
                        return Err(AppError::SQLError(e.into()));
                    }
                }
            }
            Err(e) => {
                return Err(AppError::PreparedCashedError(e.into()));
            }
        }
    }

    pub async fn execute(&self, query: &str, params: &[&DynToSqlSync]) -> Result<u64, AppError> {
        let stmt = self.client.prepare_cached(query).await;
        match stmt {
            Ok(stmt) => {
                let result = self.client.execute(&stmt, params).await;
                match result {
                    Ok(result) => Ok(result),
                    Err(e) => {
                        return Err(AppError::SQLError(e.into()));
                    }
                }
            }
            Err(e) => {
                return Err(AppError::PreparedCashedError(e.into()));
            }
        }
    }
}

pub async fn tx_statement(tx: &Transaction<'_>, sql: &String) -> Result<Statement, AppError> {
    let stmt = tx.prepare(&sql).await;

    match stmt {
        Ok(stmt) => Ok(stmt),
        Err(e) => {
            return Err(AppError::PreparedCashedError(e.into()));
        }
    }
}

pub async fn tx_execute(
    tx: &Transaction<'_>,
    stmt: &Statement,
    params: &[&'_ DynToSqlSync],
) -> Result<u64, AppError> {
    let result = tx.execute(stmt, params).await;

    match result {
        Ok(count) => Ok(count),
        Err(e) => Err(AppError::SQLError(e.into())),
    }
}
