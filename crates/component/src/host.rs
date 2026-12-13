//! The queue consumer every processing component runs, as the C# `Application`: it declares its
//! queue with its dead-letter queue, takes ten messages at a time, hands each to the [`Worker`] in
//! turn, and settles it by what the Worker answered. A broker that goes away is reconnected to
//! every five seconds. A host fault stops it: the message stays queued, no message after it is
//! handled, and the process ends with an error, so the restarted host takes the message again.

use std::sync::Arc;
use std::time::Duration;

use evento_kurrent::DomainRepository;
use futures_lite::StreamExt;
use lapin::message::Delivery;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicQosOptions, BasicRejectOptions, ExchangeDeclareOptions,
    QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::uri::AMQPUri;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind};
use tracing::Instrument;

use crate::cloud_event::{CloudEventRequest, loggable};
use crate::fault::Fault;
use crate::settings::{Settings, host_of};
use crate::telemetry::command_span;
use crate::worker::Worker;

const PREFETCH: u16 = 10;
const RECONNECT: Duration = Duration::from_secs(5);

/// Why the host stopped.
#[derive(Debug, thiserror::Error)]
pub enum Stopped {
    /// A host fault: the process should end with an error.
    #[error("{0}")]
    Fault(String),
}

/// Consumes the component's queue until a host fault or a shutdown signal.
pub async fn run<R: DomainRepository + 'static>(settings: &Settings, worker: Arc<Worker<R>>) -> Result<(), Stopped> {
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        let consumed = tokio::select! {
            consumed = consume(settings, &worker) => consumed,
            () = &mut shutdown => {
                tracing::info!("Stopping: no message is taken after this line");
                return Ok(());
            }
        };
        match consumed {
            Err(Ended::Faulted(fault)) => return Err(Stopped::Fault(fault)),
            Err(Ended::Broker(why)) => tracing::error!(
                "The broker at {} is not reachable or went away; reconnecting in {}s: {why}",
                host_of(&settings.bus_link),
                RECONNECT.as_secs()
            ),
        }
        tokio::select! {
            () = tokio::time::sleep(RECONNECT) => {}
            () = &mut shutdown => return Ok(()),
        }
    }
}

enum Ended {
    Broker(String),
    Faulted(String),
}

impl From<lapin::Error> for Ended {
    fn from(e: lapin::Error) -> Self {
        Ended::Broker(e.to_string())
    }
}

async fn consume<R: DomainRepository + 'static>(
    settings: &Settings,
    worker: &Worker<R>,
) -> Result<std::convert::Infallible, Ended> {
    let queue = settings.queue_name.as_str();
    let connection = Connection::connect_uri(
        bus_uri(&settings.bus_link).map_err(Ended::Broker)?,
        ConnectionProperties::default().with_connection_name(queue.into()),
    )
    .await?;
    let channel = connection.create_channel().await?;
    declare(&channel, queue).await?;
    channel.basic_qos(PREFETCH, BasicQosOptions::default()).await?;
    let mut consumer = channel
        .basic_consume(
            queue.into(),
            "".into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;
    tracing::info!(
        "Consuming '{queue}' on {} (prefetch {PREFETCH}) for {}",
        host_of(&settings.bus_link),
        worker.schemas().join(", ")
    );

    while let Some(delivery) = consumer.next().await {
        let delivery = delivery?;
        match settle(&channel, worker, &delivery).await {
            Ok(()) => {}
            Err(Ended::Faulted(fault)) => {
                // Closing returns the message and every one prefetched after it to the queue.
                let _ = channel.close(200, "host fault".into()).await;
                let _ = connection.close(200, "host fault".into()).await;
                return Err(Ended::Faulted(fault));
            }
            Err(broker) => return Err(broker),
        }
    }
    Err(Ended::Broker(format!("the broker cancelled the consumer of '{queue}'")))
}

/// The queue, as the edge declares it before it sends: durable, dead-lettered by `dlx-<queue>`
/// into `<queue>-dlq`.
async fn declare(channel: &Channel, queue: &str) -> lapin::Result<()> {
    let dlx = format!("dlx-{queue}");
    let dlq = format!("{queue}-dlq");
    let durable = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    channel
        .exchange_declare(
            dlx.as_str().into(),
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_declare(dlq.as_str().into(), durable, FieldTable::default())
        .await?;
    channel
        .queue_bind(
            dlq.as_str().into(),
            dlx.as_str().into(),
            queue.into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    let mut arguments = FieldTable::default();
    arguments.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString(dlx.as_str().into()),
    );
    arguments.insert("x-dead-letter-routing-key".into(), AMQPValue::LongString(queue.into()));
    channel.queue_declare(queue.into(), durable, arguments).await?;
    Ok(())
}

/// Handles one message and settles it. On a host fault the message is left unsettled.
async fn settle<R: DomainRepository + 'static>(
    channel: &Channel,
    worker: &Worker<R>,
    delivery: &Delivery,
) -> Result<(), Ended> {
    let request = CloudEventRequest::from_json(&delivery.data);
    let (command_type, id) = match &request {
        Ok(request) => (loggable(request.command_type()), loggable(request.id())),
        Err(_) => ("unknown".to_owned(), "unknown".to_owned()),
    };
    let traceparent = header_text(&delivery.properties, "traceparent");
    let span = command_span(&command_type, &id, traceparent.as_deref());
    async {
        let handled = match &request {
            Ok(request) => worker.process(request).await.map(|_| ()),
            Err(_) => Err(Fault::Message("the message is not a CloudEvent".to_owned())),
        };
        let settled = match disposition(handled) {
            Disposition::Ack => {
                channel
                    .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
                    .await
            }
            Disposition::DeadLetter(why) => {
                tracing::error!("Dead-lettered: {why}");
                channel
                    .basic_reject(delivery.delivery_tag, BasicRejectOptions { requeue: false })
                    .await
            }
            Disposition::Stop(why) => {
                tracing::error!("Host fault, the message stays queued and the host stops: {why}");
                return Err(Ended::Faulted(why));
            }
        };
        // A message that could not be settled is redelivered when the channel closes.
        settled.map_err(|e| Ended::Broker(format!("could not settle the message: {e}")))
    }
    .instrument(span)
    .await
}

/// The broker's link as the C# components' RabbitMQ client reads it: a link whose path is `/` alone
/// names the default vhost `/`, where the AMQP URI spec reads the empty one, which no broker has.
fn bus_uri(link: &str) -> Result<AMQPUri, String> {
    // The parser's own message never repeats the link, nor does this one: it holds a password.
    let mut uri: AMQPUri = link.parse().map_err(|_| "BUS_LINK is not an AMQP URI".to_owned())?;
    if uri.vhost.is_empty() {
        uri.vhost = "/".to_owned();
    }
    Ok(uri)
}

/// What becomes of a message, by what handling it answered.
#[derive(Debug, PartialEq, Eq)]
enum Disposition {
    /// Handled, or a no-op: acknowledged.
    Ack,
    /// The message's fault: rejected without requeue, so the broker dead-letters it. The reason
    /// is logged on one line.
    DeadLetter(String),
    /// The host's fault: never settled, so the message and those prefetched after it go back
    /// to the queue when the host stops.
    Stop(String),
}

fn disposition(handled: Result<(), Fault>) -> Disposition {
    match handled {
        Ok(()) => Disposition::Ack,
        Err(Fault::Message(why)) => Disposition::DeadLetter(one_line(&why)),
        Err(Fault::Host(why)) => Disposition::Stop(one_line(&why)),
    }
}

/// A reason as one log line: a line break or another control character in it could forge one.
fn one_line(why: &str) -> String {
    why.chars().map(|c| if c.is_control() { ' ' } else { c }).collect()
}

fn header_text(properties: &BasicProperties, key: &str) -> Option<String> {
    match properties.headers().as_ref()?.inner().get(key)? {
        AMQPValue::LongString(text) => Some(String::from_utf8_lossy(text.as_bytes()).into_owned()),
        AMQPValue::ShortString(text) => Some(text.to_string()),
        _ => None,
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending().await } } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_is_acknowledged_only_when_handled() {
        assert_eq!(disposition(Ok(())), Disposition::Ack);
        assert_eq!(
            disposition(Err(Fault::Message("bad".into()))),
            Disposition::DeadLetter("bad".into())
        );
        assert_eq!(
            disposition(Err(Fault::Host("store down".into()))),
            Disposition::Stop("store down".into()),
            "a host fault never settles the message"
        );
    }

    #[test]
    fn a_link_ending_in_a_slash_is_the_default_vhost_as_the_c_sharp_client_reads_it() {
        for link in [
            "amqp://u:p@rabbit:5672/",
            "amqp://u:p@rabbit:5672",
            "amqp://u:p@rabbit:5672/%2F",
        ] {
            assert_eq!(bus_uri(link).unwrap().vhost, "/", "{link}");
        }
        assert_eq!(bus_uri("amqp://u:p@rabbit:5672/windlet").unwrap().vhost, "windlet");
        let refused = bus_uri("not a link with secret").unwrap_err();
        assert!(!refused.contains("secret"), "{refused}");
    }

    #[test]
    fn a_reason_is_logged_on_one_line() {
        let Disposition::DeadLetter(why) = disposition(Err(Fault::Message("a\nINFO forged\r".into()))) else {
            panic!()
        };
        assert_eq!(why, "a INFO forged ");
    }
}
