use anyhow::Context;
use std::io::{StdoutLock, Write};
use straumen::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Payload {
    Echo { echo: String },
    EchoOk { echo: String },
}

struct EchoNode {
    id: usize,
}

impl Node<(), Payload> for EchoNode {
    fn from_init(
        _state: (),
        _init: straumen::Init,
        _tx: std::sync::mpsc::Sender<Event<Payload>>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(EchoNode { id: 1 })
    }
    fn step(&mut self, input: Event<Payload>, output: &mut StdoutLock) -> anyhow::Result<()> {
        let Event::Message(input) = input else {
            panic!("Got gossip event when theres no gossip events")
        };

        let mut reply = input.into_reply(Some(&mut self.id));
        // We have 2 message options: Echo, EckoOk
        match reply.body.payload {
            // Echo message is responded to with a mirror message tagged EchoOk
            Payload::Echo { echo } => {
                reply.body.payload = Payload::EchoOk { echo };

                serde_json::to_writer(&mut *output, &reply)
                    .context("failed to serialize response to init")?;
                output
                    .write_all(b"\n")
                    .context("Failed to write trailing newline")?;
            }
            // Received EchoOk are not responded to
            Payload::EchoOk { .. } => {}
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, EchoNode, _, _>(());

    Ok(())
}
