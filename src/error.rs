use anyhow::Error as AnyhowError;
use thiserror::Error;

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AppError {
    #[error("로거 생성 오류: {0:?}")]
    SettingLoggerError(AnyhowError),

    #[error("로그 파일 경로 오류: {0:?}")]
    IoError(AnyhowError),

    #[error("Pool 생성 오류: {0:?}")]
    PoolCreationError(AnyhowError),

    #[error("DB Client 반환 오류: {0:?}")]
    ClientError(AnyhowError),

    #[error("Transaction 생성 오류: {0:?}")]
    TransactionCreation(AnyhowError),

    #[error("Prepared cash 오류: {0:?}")]
    PreparedCashedError(AnyhowError),

    #[error("Query execution 오류: {0:?}")]
    SQLError(AnyhowError),

    #[error("CopySink 오류: {0:?}")]
    CopySink(AnyhowError),

    #[error("Copy Writer 오류: {0:?}")]
    CopyWriter(AnyhowError),

    #[error("Copy Writer Finish 오류: {0:?}")]
    CopyWriterFinish(AnyhowError),

    #[error("Transaction Commit 오류: {0:?}")]
    TransactionCommit(AnyhowError),

    #[error("테이블 데이터 없음: TableName: {0}")]
    EmptyTableRow(String),

    #[error("Http get 호출 에러: {0:?}")]
    HttpGetRequest(AnyhowError),

    #[error("Http body aggregation 호출 에러: {0:?}")]
    HttpBodyAggregation(AnyhowError),

    #[error("serde_json from_slice 호출 에러: {0:?}")]
    SerdeJsonFromSlice(AnyhowError),

    #[error("hyper handshake 에러: {0:?}")]
    HyperHandshake(AnyhowError),

    #[error("hyper request 에러: {0:?}")]
    HyperRequest(AnyhowError),

    #[error("hyper body to_bytes 에러: {0:?}")]
    HyperBodyParsing(AnyhowError),

    #[error("일치하는 Postgres type 없음: {0:?} 의 {1:?}")]
    UnknownPgType(String, String),

    #[error("Reqwest get error: {0:?}")]
    ReqwestGet(AnyhowError),

    #[error("Reader error: {0:?}")]
    Reader(AnyhowError),

    #[error("Excel Read error: {0:?}")]
    ExcelRead(AnyhowError),

    #[error("Excel Sheet 명칭이 잘못됨")]
    ExcelSheet,

    #[error("Excel Read error: {0:?}")]
    ExcelSheetIter(AnyhowError),

    #[error("expected at least one record but got none")]
    ExcelEmptyRecord,

    #[error("{0:?}")]
    ExcelSheetRowResult(AnyhowError),

    #[error("엑셀 시트 타입 오류")]
    InvalidExcelType,

    #[error("Excel Read error: {0:?}")]
    ExcelSheetRange(AnyhowError),

    #[error("구글시트 에러: {0:?}")]
    GoogleSheet(AnyhowError),

    #[error("SES error: {0:?}")]
    SendMail(AnyhowError),
}
