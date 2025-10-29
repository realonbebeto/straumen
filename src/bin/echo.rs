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
    fn from_init(_state: (), _init: straumen::Init) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(EchoNode { id: 1 })
    }
    fn step(&mut self, input: Message<Payload>, output: &mut StdoutLock) -> anyhow::Result<()> {
        // We have 4 message options: Init, InitOk, Echo, EckoOk
        match input.body.payload {
            // Echo message is responded to with a mirror message tagged EchoOk
            Payload::Echo { echo } => {
                let reply = Message {
                    src: input.dst,
                    dst: input.src,
                    body: Body {
                        id: Some(self.id),
                        in_reply_to: input.body.id,
                        payload: Payload::EchoOk { echo },
                    },
                };
                serde_json::to_writer(&mut *output, &reply)
                    .context("failed to serialize response to init")?;
                output
                    .write_all(b"\n")
                    .context("Failed to write trailing newline")?;
                self.id += 1;
            }
            // Receive EchoOk/InitOk are not responded to
            Payload::EchoOk { .. } => {}
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, EchoNode, _>(());

    Ok(())
}
