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
    fn from_init(
        _state: (),
        init: Init,
        _tx: std::sync::mpsc::Sender<Event<Payload>>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(UniqueNode {
            node: init.node_id,
            id: 1,
        })
    }
    fn step(&mut self, input: Event<Payload>, output: &mut StdoutLock) -> anyhow::Result<()> {
        let Event::Message(input) = input else {
            panic!("Got gossip event where theres no gossip events")
        };
        let mut reply = input.into_reply(Some(&mut self.id));
        // We have 2 message options: Generate, GenerateOk
        match reply.body.payload {
            // Echo message is responded to with a mirror message tagged EchoOk
            Payload::Generate => {
                let gid = format!("{}-{}", self.node, self.id);
                reply.body.payload = Payload::GenerateOk { id: gid };

                serde_json::to_writer(&mut *output, &reply)
                    .context("failed to serialize response to init")?;
                output
                    .write_all(b"\n")
                    .context("Failed to write trailing newline")?;
            }
            // Received GenerateOk are not responded to
            Payload::GenerateOk { .. } => bail!("Received generate_ok message"),
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, UniqueNode, _, _>(());

    Ok(())
}
