//! Sending a handle's publish: the PUBLISH the client writes, and the publish that waits while
//! the server's receive maximum holds it back.

use alloc::format;
use alloc::string::{String, ToString};
use core::mem;

use embedded_io_async::{Read, Write};
use rust_mqtt::client::MqttError as ClientError;
use rust_mqtt::client::options::{PublicationOptions, TopicReference};
use rust_mqtt::types::{MqttBinary, MqttString, MqttStringPair, TopicName};

use super::{Session, State, USER_PROPERTIES, lost};
use crate::heap::error::MqttError;
use crate::heap::link::{Link, Shared, Staged};
use crate::topic::is_mqtt_text;

/// A publish taken from its slot and not yet answered. One the server's receive maximum holds back
/// waits in the session's state, and no command is served until it is answered or a shutdown
/// refuses it.
pub(super) struct HeldPublish {
    index: usize,
    /// The slot's buffers, moved out for the send and back with the answer, so they keep their
    /// capacity.
    staged: Staged,
}

impl HeldPublish {
    /// The publish staged in slot `index`.
    pub(super) fn take(link: &Link, index: usize) -> Self {
        let staged = link.slots[index]
            .staged
            .lock(|staged| mem::take(&mut *staged.borrow_mut()));
        Self { index, staged }
    }

    fn answer(self, link: &Link, answer: Result<(), MqttError>) {
        let slot = &link.slots[self.index];
        slot.staged.lock(|slot| *slot.borrow_mut() = self.staged);
        slot.done.signal(answer);
    }

    /// Answers a publish that will not be sent: nothing of it was written.
    pub(super) fn refuse(self, link: &Link, reason: String) {
        let refused = MqttError::NotSent {
            topic: self.staged.topic.clone(),
            reason,
        };
        self.answer(link, Err(refused));
    }
}

/// Sends the publish in `state` and answers it, or leaves it there while the server's receive
/// maximum is full. Returns whether the PUBLISH was written.
pub(super) async fn try_publish<Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
) -> Result<bool, MqttError> {
    // It is sent from where it waits: the buffers' handles are not moved for a try.
    let Some(publish) = &state.waiting else {
        return Ok(false);
    };
    let (answer, ended) = match send(client, &publish.staged).await {
        Err(Refusal::Quota) => return Ok(false),
        Ok(()) => (Ok(()), Ok(true)),
        Err(Refusal::Message(error)) => (Err(error), Ok(false)),
        Err(Refusal::Write(failure)) => {
            let unknown = MqttError::Connection(format!(
                "the publish to {:?} was being written, so whether the server has it is \
                 unknown: {failure}",
                publish.staged.topic
            ));
            (Err(unknown), Err(MqttError::Connection(failure)))
        }
        Err(Refusal::Session(error)) => (Err(error.clone()), Err(error)),
    };
    if let Some(publish) = state.waiting.take() {
        publish.answer(link, answer);
    }
    ended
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
