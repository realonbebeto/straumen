use anyhow::{Context, bail};
use std::io::{StdoutLock, Write};
use straumen::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Payload {
    Generate,
    GenerateOk { id: String },
}

struct UniqueNode {
    node: String,
    id: usize,
}

impl Node<(), Payload> for UniqueNode {
    fn from_init(_state: (), init: Init) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(UniqueNode {
            node: init.node_id,
            id: 1,
        })
    }
    fn step(&mut self, input: Message<Payload>, output: &mut StdoutLock) -> anyhow::Result<()> {
        // We have 4 message options: Init, InitOk, Echo, EckoOk
        match input.body.payload {
            // Echo message is responded to with a mirror message tagged EchoOk
            Payload::Generate => {
                let gid = format!("{}-{}", self.node, self.id);
                let reply = Message {
                    src: input.dst,
                    dst: input.src,
                    body: Body {
                        id: Some(self.id),
                        in_reply_to: input.body.id,
                        payload: Payload::GenerateOk { id: gid },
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
            Payload::GenerateOk { .. } => bail!("Received generate_ok message"),
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, UniqueNode, _>(());

    Ok(())
}
