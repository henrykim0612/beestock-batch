use std::env;

use bevy_reflect::Reflect;
use bytes::buf::Reader as BytesBufReader;
use bytes::Bytes;
use deadpool_postgres::Transaction;
use futures::pin_mut;
use quick_xml::events::Event;
use quick_xml::reader::Reader as XmlReader;
use tokio::sync::mpsc;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::database::{DBConnector, DynToSqlSync, PgCopyStream};
use crate::entity::delete_from;
use crate::entity::news_languages_entity::get_news_language_sql;
use crate::error::AppError;
use crate::helper::logger::DebugLogger;
use crate::http::fetch_xml_reader;

const TABLE_NAME: &str = "global_news";
const NATIONS: [&str; 8] = ["de", "en-CA", "en-GB", "en-US", "ko", "ja", "fr", "zh-CN"];

pub async fn update_global_news() -> Result<(), AppError> {
    let logger = DebugLogger::new("Global News");
    logger.start();

    let mut db_connector = DBConnector::build().await?;

    // Transaction
    let transaction = db_connector.transaction().await?;

    // Delete all
    let deleted_count = delete_from(&transaction, TABLE_NAME, None).await?;
    logger.deleted_rows(deleted_count);

    // Senders
    let (tx, mut rx) = mpsc::channel(100);
    // Threads(tx 원본은 깡통이라 +1)
    let mut join_handles = Vec::with_capacity(NATIONS.len() + 1);

    for nation in NATIONS {
        let clone_tx = tx.clone();

        let handle = tokio::spawn(async move {
            if let Ok(db_connector) = DBConnector::build().await {
                let sql = get_news_language_sql();
                if let Ok(topics) = db_connector.query(&sql, &[&nation]).await {
                    let api_tuples = make_api_tuples(topics);
                    for tp in api_tuples {
                        if let Ok(resp) = fetch_xml_reader(tp.1).await {
                            if let Ok(new_entities) = make_entities_from_xml(resp, tp.0).await {
                                clone_tx.send(new_entities).await.unwrap();
                            }
                        }
                    }
                };
            }
        });

        join_handles.push(handle);
    }

    // 원본은 빈값 전달
    join_handles.push(tokio::spawn(async move {
        tx.send(vec![]).await.unwrap();
    }));

    // Receiver
    let mut inserted_count = 0;
    while let Some(new_entities) = rx.recv().await {
        inserted_count += copy_from_stdin_binary(new_entities, &transaction).await?;
    }

    for handle in join_handles {
        handle.await.unwrap();
    }

    // Transaction Commit
    if let Err(e) = transaction.commit().await {
        return Err(AppError::TransactionCommit(e.into()));
    }

    logger.end_with_saved_rows(inserted_count);
    Ok(())
}

fn make_api_tuples(topics: Vec<Row>) -> Vec<(Topic, String)> {
    let news_url = env::var("GOOGLE_NEWS_URL").unwrap();

    topics
        .into_iter()
        .map(|row| {
            let id: String = row.get("id");
            let topic_key: String = row.get("topic_key");
            let url_params: String = row.get("url_params");

            (
                Topic {
                    id: id.clone(),
                    topic_name: row.get("topic_name"),
                    topic_key: topic_key.clone(),
                },
                format!("{news_url}/{topic_key}?hl={id}&{url_params}"),
            )
        })
        .collect::<Vec<_>>()
}

async fn make_entities_from_xml(
    mut reader: XmlReader<BytesBufReader<Bytes>>,
    topic: Topic,
) -> Result<Vec<NewEntity>, AppError> {
    reader.config_mut().trim_text(true);

    let mut new_entities = vec![];

    let mut current_tag_tp = (XmlTagStatus::Ready, XmlTagStatus::Ready);
    let mut contents: [String; 4] = [String::new(), String::new(), String::new(), String::new()];

    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Err(e) => panic!("Error at position {}: {:?}", reader.buffer_position(), e),
            Ok(Event::Eof) => break,
            Ok(Event::Start(e)) => match e.name().as_ref() {
                b"item" => {
                    current_tag_tp.0 = XmlTagStatus::ItemStart;
                }
                b"title" => {
                    if current_tag_tp.0 == XmlTagStatus::ItemStart {
                        current_tag_tp.1 = XmlTagStatus::Title;
                    }
                }
                b"link" => {
                    if current_tag_tp.0 == XmlTagStatus::ItemStart {
                        current_tag_tp.1 = XmlTagStatus::Link;
                    }
                }
                b"pubDate" => {
                    if current_tag_tp.0 == XmlTagStatus::ItemStart {
                        current_tag_tp.1 = XmlTagStatus::PubDate;
                    }
                }
                b"source" => {
                    if current_tag_tp.0 == XmlTagStatus::ItemStart {
                        current_tag_tp.1 = XmlTagStatus::Source;
                    }
                }
                _ => {}
            },
            Ok(Event::End(e)) => match e.name().as_ref() {
                b"item" => {
                    current_tag_tp.0 = XmlTagStatus::ItemEnd;
                    new_entities.push(NewEntity {
                        id: format!("{}", Uuid::new_v4()),
                        news_language: topic.id.clone(),
                        topic: topic.topic_name.clone(),
                        title: contents[0].clone(),
                        link_url: contents[1].clone(),
                        published_date: contents[2].clone(),
                        source: contents[3].clone(),
                        summary: "".to_string(),
                    })
                }
                _ => {}
            },
            Ok(Event::Text(e)) => {
                if current_tag_tp.0 == XmlTagStatus::ItemStart {
                    match current_tag_tp.1 {
                        XmlTagStatus::Title => {
                            contents[0] = e.unescape().unwrap().into_owned();
                        }
                        XmlTagStatus::Link => {
                            contents[1] = e.unescape().unwrap().into_owned();
                            // 썸네일 이미지를 얻기 위해 url 호출을 시도함
                            // TODO: 보류
                            // if let Ok(body) = reqwest_get_text(contents[1].clone()).await {
                            //     let _ = find_thumbnail_image(body);
                            // } else {
                            //     println!("????")
                            // }
                        }
                        XmlTagStatus::PubDate => {
                            contents[2] = e.unescape().unwrap().into_owned();
                        }
                        XmlTagStatus::Source => {
                            contents[3] = e.unescape().unwrap().into_owned();
                        }
                        _ => {}
                    }
                    current_tag_tp.1 = XmlTagStatus::Ready;
                }
            }
            _ => (),
        }
        buf.clear();
    }

    Ok(new_entities)
}

// 패턴으로 썸네일 이미지 찾기
// fn find_thumbnail_image(body: String) {
//     let patterns: [(Regex, bool);3] = [
//         (Regex::new("og:image[\"|\']\\s+itemprop=[\"|\']image[\"|\']\\s+content=[\"|\']([http|https].+)[\"|\'][\\s+/>|/>|\\s+>|>]").unwrap(), true),
//          (Regex::new("og:image[\"|\']\\s+content=[\"|\']([http|https].+)[\"|\'][\\s+/>|/>|\\s+>|>]").unwrap(), true),
//           (Regex::new("content=[\"|\']([http|https].+)[\"|\']\\s+property=[\"|\']og:image[\"|\'][\\s+/>|/>|\\s+>|>]").unwrap(), false)
//     ];
//     // (패턴, 첫번째 또는 마지막 매치값)
//     for pattern in patterns {
//         for caps in pattern.0.captures_iter(&body) {
//             let split = caps
//                 .get(1)
//                 .unwrap()
//                 .as_str()
//                 .split("\"")
//                 .collect::<Vec<_>>();
//             let matched_str = if pattern.1 {
//                 split[0]
//             } else {
//                 split[split.len() - 1]
//             };
//             println!("{:?}", matched_str);
//             break;
//         }
//     }
// }

// Binary Copy
async fn copy_from_stdin_binary(
    data: Vec<NewEntity>,
    tx: &Transaction<'_>,
) -> Result<u64, AppError> {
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

            if !data.is_empty() {
                let mut data_iter = data.into_iter();
                while let Some(d) = data_iter.next() {
                    let mut row: Vec<&'_ DynToSqlSync> = Vec::with_capacity(8);

                    row.push(&d.id);
                    row.push(&d.news_language);
                    row.push(&d.topic);
                    row.push(&d.published_date);
                    row.push(&d.title);
                    row.push(&d.summary);
                    row.push(&d.source);
                    row.push(&d.link_url);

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

#[derive(Debug)]
struct Topic {
    id: String,
    topic_key: String,
    topic_name: String,
}

#[derive(PartialEq, Debug)]
enum XmlTagStatus {
    Ready,
    ItemStart,
    ItemEnd,
    Title,
    Link,
    PubDate,
    Source,
}

#[derive(Debug, Reflect, Default)]
struct NewEntity {
    id: String,
    news_language: String,
    topic: String,
    published_date: String,
    title: String,
    summary: String,
    source: String,
    // thumbnail_image_url: String,
    link_url: String,
}

impl PgCopyStream for NewEntity {}
