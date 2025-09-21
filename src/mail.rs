use aws_config::BehaviorVersion;
use aws_sdk_sesv2::config::Region;
use aws_sdk_sesv2::Client;

use aws_sdk_sesv2::types::{Body, Content, Destination, EmailContent, Message as SesMessage};
use std::env;
use std::fmt::Debug;
use std::string::ToString;

use crate::error::AppError;
use lettre::transport::smtp::authentication::Credentials;
use lettre::{Message, SmtpTransport, Transport};
use log::error;

const SUBJECT: &str = "[BEESTOCK] beestock-s error";
const TO: &str = "Henry.Kim <hyeongjong90@gmail.com>";
const FROM: &str = "Beestock <noreply@beestock.info>";

pub fn send_error_email(err: &dyn Debug, additional_message: Option<String>) {
    let message = if additional_message.is_some() {
        format!("{:?}, Detail: {}", err, additional_message.unwrap())
    } else {
        format!("{:?}", err)
    };

    // cfg.host = Some(env::var("DB_HOST").unwrap());
    let email = Message::builder()
        .from(FROM.parse().unwrap())
        .to(TO.parse().unwrap())
        .subject(SUBJECT)
        .body(message);

    match email {
        Ok(email) => {
            let username = env::var("EMAIL_USERNAME").unwrap();
            let password = env::var("EMAIL_PASSWORD").unwrap();
            let creds = Credentials::new(username, password);

            // Open a remote connection to gmail
            let host = env::var("EMAIL_HOST").unwrap();
            let mailer = SmtpTransport::relay(host.as_str())
                .unwrap()
                .credentials(creds)
                .build();

            // Send the email
            let email_trans = env::var("EMAIL_TRANS").unwrap();
            if email_trans.eq("Y") {
                match mailer.send(&email) {
                    Ok(_) => (),
                    Err(e) => {
                        error!("메일 전송 실패: {:?}", e);
                        ()
                    }
                }
            } else {
                ()
            }
        }
        Err(e) => {
            error!("메일 객체 생성 실패: {:?}", e);
            ()
        }
    }
}

pub async fn send_error_email_v2<T>(message: &T) -> Result<(), AppError>
where
    T: Debug,
{
    let email_trans = env::var("EMAIL_TRANS").unwrap();
    if email_trans.eq("Y") {
        // let region_provider =
        //     RegionProviderChain::default_provider().or_else(Region::new("ap-northeast-2"));
        let config = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new("ap-northeast-2"))
            .load()
            .await;
        let client = Client::new(&config);

        let mut dest: Destination = Destination::builder().build();
        dest.to_addresses = Some(vec![TO.to_string()]);

        let subject_content = Content::builder()
            .data(SUBJECT)
            .charset("UTF-8")
            .build()
            .expect("building Content");

        let body_content = Content::builder()
            .data(format!("{:#?}", message))
            .charset("UTF-8")
            .build()
            .expect("building Content");
        let body = Body::builder().text(body_content).build();

        let msg = SesMessage::builder()
            .subject(subject_content)
            .body(body)
            .build();

        let email_content = EmailContent::builder().simple(msg).build();

        match client
            .send_email()
            .from_email_address(FROM)
            .destination(dest)
            .content(email_content)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => Err(AppError::SendMail(e.into())),
        }
    } else {
        Ok(())
    }
}
