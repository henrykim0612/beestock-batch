use std::collections::HashMap;
use std::iter::zip;
use std::time::Duration;

use bytes::buf::Reader as BytesBufReader;
use bytes::{Buf, Bytes};
use csv::Reader;
use futures::StreamExt;
use log::error;
use quick_xml::reader::Reader as XmlReader;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::AppError;
use crate::API_BUFFER_SIZE;

pub fn string_to_none(data: Option<StringOrNumber>) -> Option<f64> {
    if data.is_none() {
        None
    } else {
        match data.unwrap() {
            StringOrNumber::Number(value) => Some(value.clone()),
            _ => None,
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(untagged)]
pub enum StringOrNumber {
    String(String),
    Number(f64),
}

pub async fn fetch<T>(url: String) -> Result<T, AppError>
where
    T: DeserializeOwned,
{
    let result = loop {
        // println!("{}", &url);
        match reqwest::get(&url).await {
            Ok(resp) => match resp.text().await {
                Ok(body) => match serde_json::from_str(&body) {
                    Ok(result) => {
                        break result;
                    }
                    Err(_) => {
                        error!(
                            "body: {}:  Http body to serde_json parsing error: {}",
                            body, &url
                        );
                    }
                },
                Err(_) => {
                    error!("{}: Http response text parsing error", &url);
                }
            },
            Err(_) => {
                error!("{}: Http request error", &url);
            }
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    };

    Ok(result)
}

pub async fn fetch_iter<T>(api_urls: Vec<String>) -> Vec<T>
where
    T: DeserializeOwned,
{
    let futures = api_urls
        .into_iter()
        // .inspect(|url| println!("{}", url))
        .map(|url| async { fetch::<T>(url).await.unwrap() });
    let stream = futures::stream::iter(futures).buffer_unordered(*API_BUFFER_SIZE);
    stream.collect::<Vec<_>>().await
}

pub async fn fetch_iter_tuple<T, S>(api_tuples: Vec<(S, String)>) -> Vec<(S, T)>
where
    T: DeserializeOwned,
{
    let futures = api_tuples
        .into_iter()
        // .inspect(|api| println!("{}", api.1))
        .map(|tuple| async { (tuple.0, fetch::<T>(tuple.1).await.unwrap()) });
    let stream = futures::stream::iter(futures).buffer_unordered(*API_BUFFER_SIZE);
    stream.collect::<Vec<_>>().await
}

pub async fn fetch_iter_tuple_with_api_url<T, S>(
    api_tuples: Vec<(S, String)>,
) -> Vec<(S, T, String)>
where
    T: DeserializeOwned,
{
    let futures = api_tuples
        .into_iter()
        // .inspect(|api| println!("{}", api.1))
        .map(|tuple| async { (tuple.0, fetch::<T>(tuple.1.clone()).await.unwrap(), tuple.1) });
    let stream = futures::stream::iter(futures).buffer_unordered(*API_BUFFER_SIZE);
    stream.collect::<Vec<_>>().await
}

pub async fn fetch_iter_hashmap<T>(api_tuples: Vec<(String, String)>) -> HashMap<String, Vec<T>>
where
    T: DeserializeOwned,
{
    let result = fetch_iter_tuple(api_tuples).await;
    HashMap::from_iter(result)
}

pub async fn fetch_iter_zip<T, S>(a: Vec<S>, b: Vec<String>) -> Vec<(S, T)>
where
    T: DeserializeOwned,
{
    let iter_zip = zip(a, b);
    let futures = iter_zip.map(|z| async { (z.0, fetch::<T>(z.1).await.unwrap()) });
    let stream = futures::stream::iter(futures).buffer_unordered(*API_BUFFER_SIZE);
    stream.collect::<Vec<_>>().await
}

pub async fn fetch_iter_ordered<T>(api_urls: Vec<String>) -> Vec<T>
where
    T: DeserializeOwned,
{
    let futures = api_urls
        .into_iter()
        .map(|url| async { fetch::<T>(url).await.unwrap() });
    let stream = futures::stream::iter(futures).buffered(*API_BUFFER_SIZE);
    stream.collect::<Vec<_>>().await
}

pub async fn fetch_csv_reader(url: String) -> Result<Reader<BytesBufReader<Bytes>>, AppError> {
    match reqwest::get(&url).await {
        Ok(resp) => match resp.bytes().await {
            Ok(bytes) => Ok(Reader::from_reader(bytes.reader())),
            Err(e) => Err(AppError::Reader(e.into())),
        },
        Err(e) => Err(AppError::ReqwestGet(e.into())),
    }
}

pub async fn fetch_xml_reader(url: String) -> Result<XmlReader<BytesBufReader<Bytes>>, AppError> {
    match reqwest::get(&url).await {
        Ok(resp) => match resp.bytes().await {
            Ok(bytes) => Ok(XmlReader::from_reader(bytes.reader())),
            Err(e) => Err(AppError::Reader(e.into())),
        },
        Err(e) => Err(AppError::ReqwestGet(e.into())),
    }
}
