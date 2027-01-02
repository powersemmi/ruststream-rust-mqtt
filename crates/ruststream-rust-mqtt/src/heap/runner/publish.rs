//! Sending a handle's publish: the wait while the server's receive maximum holds it back, its
//! deadline, and the PUBLISH the client writes.

use alloc::format;
use alloc::string::{String, ToString};
use core::future::poll_fn;
use core::mem;
use core::pin::{Pin, pin};
use core::task::Poll;
use core::time::Duration;

use embassy_futures::select::{Either3, select3};
use embedded_io_async::{Read, Write};
use rust_mqtt::client::MqttError as ClientError;
use rust_mqtt::client::event::Event;
use rust_mqtt::client::options::{PublicationOptions, TopicReference};
use rust_mqtt::types::{MqttBinary, MqttString, MqttStringPair, TopicName};

use super::{SUBSCRIPTION_IDENTIFIERS, Session, State, USER_PROPERTIES, lost, on_event};
use crate::heap::error::MqttError;
use crate::heap::link::{Link, Shared, Staged};
use crate::network::Network;
use crate::topic::is_mqtt_text;

/// Sends the publish staged in slot `index` and answers it. While the server's receive maximum
/// holds it back the runner reads, pings and watches the deadlines here.
pub(super) async fn publish_staged<N: Network, Stream: Read + Write, Ping: Future<Output = ()>>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
    index: usize,
    keep_alive: Duration,
    mut ping: Pin<&mut Ping>,
    rearm: &impl Fn() -> Ping,
) -> Result<(), MqttError> {
    let slot = &link.slots[index];
    // The staged buffers move out for the send and back after it, so they keep their capacity.
    let staged = slot
        .staged
        .lock(|staged| mem::take(&mut *staged.borrow_mut()));
    // Counts from the start of the wait, and anew from every acknowledgement.
    let mut deadline = pin!(None);
    let (answer, ended) = loop {
        match send(client, &staged).await {
            // The server's receive maximum is full: the runner reads acknowledgements until it
            // frees a place, then sends.
            Err(Refusal::Quota) => {
                if !state.publishing && !keep_alive.is_zero() {
                    deadline.set(Some(N::sleep(keep_alive)));
                }
                state.publishing = true;
                let overdue = poll_fn(|cx| {
                    if let Poll::Ready(at) = state.poll_overdue(cx) {
                        return Poll::Ready(Some(at));
                    }
                    deadline
                        .as_mut()
                        .as_pin_mut()
                        .map_or(Poll::Pending, |deadline| deadline.poll(cx).map(|()| None))
                });
                let failed = match select3(overdue, ping.as_mut(), client.poll_header()).await {
                    Either3::First(Some(at)) => Err(state.give_up(at, keep_alive)),
                    Either3::First(None) => Err(MqttError::NoAnswer {
                        awaited: "acknowledgement of an earlier publish".to_string(),
                        waited: keep_alive,
                    }),
                    Either3::Second(()) => {
                        ping.set(rearm());
                        client.ping().await.map_err(lost)
                    }
                    Either3::Third(header) => match header.map_err(lost) {
                        Ok(header) => match client.poll_body(header).await.map_err(lost) {
                            Ok(event) => {
                                if frees_a_place(&event) && !keep_alive.is_zero() {
                                    deadline.set(Some(N::sleep(keep_alive)));
                                }
                                on_event(link, client, state, event).await
                            }
                            Err(error) => Err(error),
                        },
                        Err(error) => Err(error),
                    },
                };
                // Nothing of this publish was written.
                if let Err(error) = failed {
                    let refused = MqttError::NotSent {
                        topic: staged.topic.clone(),
                        reason: error.to_string(),
                    };
                    break (Err(refused), Err(error));
                }
            }
            Err(Refusal::Message(error)) => break (Err(error), Ok(())),
            Err(Refusal::Write(failure)) => {
                let unknown = MqttError::Connection(format!(
                    "the publish to {:?} was being written, so whether the server has it is \
                     unknown: {failure}",
                    staged.topic
                ));
                break (Err(unknown), Err(MqttError::Connection(failure)));
            }
            Err(Refusal::Session(error)) => break (Err(error.clone()), Err(error)),
            Ok(()) => {
                ping.set(rearm());
                break (Ok(()), Ok(()));
            }
        }
    };
    state.publishing = false;
    state.end_wait();
    slot.staged.lock(|slot| *slot.borrow_mut() = staged);
    slot.done.signal(answer);
    ended
}

/// Whether a packet acknowledges a publish of this client.
const fn frees_a_place(event: &Event<'_, SUBSCRIPTION_IDENTIFIERS, USER_PROPERTIES>) -> bool {
    matches!(
        event,
        Event::PublishAcknowledged(_)
            | Event::PublishReceived(_)
            | Event::PublishComplete(_)
            | Event::PublishRejected(_)
    )
}

/// Why a send did not go out.
enum Refusal {
    /// The server's receive maximum is full for now.
    Quota,
    /// This message cannot be sent; the session goes on.
    Message(MqttError),
    /// The connection failed while the message was being written.
    Write(String),
    /// The session failed.
    Session(MqttError),
}

/// Sends one staged publish.
async fn send<Stream: Read + Write>(
    client: &mut Session<Stream>,
    staged: &Staged,
) -> Result<(), Refusal> {
    let refused = |reason: String| {
        Refusal::Message(MqttError::Publish {
            topic: staged.topic.clone(),
            reason,
        })
    };
    let topic = MqttString::from_str(&staged.topic)
        .ok()
        .and_then(TopicName::new)
        .ok_or_else(|| refused("not a topic the client sends".to_string()))?;
    let mut options =
        PublicationOptions::new(TopicReference::Name(topic)).qos(staged.qos.to_client());
    if staged.retain {
        options = options.retain();
    }
    let mut properties = heapless::Vec::<MqttStringPair<'_>, USER_PROPERTIES>::new();
    for (name, value) in staged.headers.iter() {
        if name == "correlation-id" {
            let data = MqttBinary::from_slice(value)
                .map_err(|_| refused("the correlation-id header is too long".to_string()))?;
            options = options.correlation_data(data);
            continue;
        }
        let text = core::str::from_utf8(value)
            .ok()
            .filter(|text| is_mqtt_text(name) && is_mqtt_text(text))
            .ok_or_else(|| {
                refused(format!(
                    "header {name:?} is not text an MQTT property carries: its name and value \
                     must be UTF-8 with no control character"
                ))
            })?;
        let text = MqttString::from_str(text)
            .map_err(|_| refused(format!("header {name:?} is too long")))?;
        match name {
            "content-type" => {
                options = options
                    .payload_format_indicator(is_text_media_type(text.as_str()))
                    .content_type(text);
            }
            "reply-to" => {
                let topic = TopicName::new(text)
                    .ok_or_else(|| refused("the reply-to header is not a topic".to_string()))?;
                options = options.response_topic(topic);
            }
            other => {
                let name = MqttString::from_str(other)
                    .map_err(|_| refused(format!("header {other:?} is too long")))?;
                properties
                    .push(MqttStringPair::new(name, text))
                    .map_err(|_| {
                        refused(format!(
                            "a publish carries at most {USER_PROPERTIES} user properties"
                        ))
                    })?;
            }
        }
    }
    options = options.user_properties(&properties);
    match client
        .publish(&options, rust_mqtt::Bytes::Borrowed(&staged.payload))
        .await
    {
        Ok(_) => Ok(()),
        Err(ClientError::SendQuotaExceeded) => Err(Refusal::Quota),
        Err(
            error @ (ClientError::ServerMaximumPacketSizeExceeded
            | ClientError::PacketMaximumLengthExceeded),
        ) => Err(refused(format!("{error:?}"))),
        Err(error @ ClientError::Network(_)) => Err(Refusal::Write(format!("{error:?}"))),
        Err(error) => Err(Refusal::Session(lost(error))),
    }
}

/// Whether a content type names text, which sets the payload format indicator.
fn is_text_media_type(content_type: &str) -> bool {
    let media = content_type.split(';').next().unwrap_or_default().trim();
    let lower = |prefix: &str| {
        media.len() >= prefix.len() && media[..prefix.len()].eq_ignore_ascii_case(prefix)
    };
    lower("text/")
        || media.eq_ignore_ascii_case("application/json")
        || media.to_ascii_lowercase().ends_with("+json")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_textual_content_type_sets_the_payload_format_indicator() {
        assert!(is_text_media_type("application/json"));
        assert!(is_text_media_type("text/plain; charset=utf-8"));
        assert!(is_text_media_type("application/vnd.api+json"));
        assert!(!is_text_media_type("application/octet-stream"));
    }
}
