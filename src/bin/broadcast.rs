use anyhow::Context;
use std::{
    collections::HashMap,
    io::{StdoutLock, Write},
};
use straumen::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Payload {
    Broadcast {
        message: usize,
    },
    BroadcastOk,
    Read,
    ReadOk {
        messages: Vec<usize>,
    },
    Topology {
        topology: HashMap<String, Vec<String>>,
    },
    TopologyOk,
}

struct BroadcastNode {
    node: String,
    id: usize,
    messages: Vec<usize>,
}

impl Node<(), Payload> for BroadcastNode {
    fn from_init(_state: (), init: Init) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(Self {
            node: init.node_id,
            id: 1,
            messages: Vec::new(),
        })
    }
    fn step(&mut self, input: Message<Payload>, output: &mut StdoutLock) -> anyhow::Result<()> {
        let mut reply = input.into_reply(Some(&mut self.id));

        match reply.body.payload {
            // Broadcast message is responded to with a mirror message tagged BroadcastOk
            Payload::Broadcast { message } => {
                self.messages.push(message);
                reply.body.payload = Payload::BroadcastOk;

                serde_json::to_writer(&mut *output, &reply)
                    .context("failed to serialize response to broadcast  ")?;
                output
                    .write_all(b"\n")
                    .context("Failed to write trailing newline")?;
                self.id += 1;
            }
            Payload::Read => {
                reply.body.payload = Payload::ReadOk {
                    messages: self.messages.clone(),
                };

                serde_json::to_writer(&mut *output, &reply)
                    .context("failed to serialize response to broadcast  ")?;
                output
                    .write_all(b"\n")
                    .context("Failed to write trailing newline")?;
            }
            Payload::Topology { .. } => {
                reply.body.payload = Payload::TopologyOk;

                serde_json::to_writer(&mut *output, &reply)
                    .context("failed to serialize topology")?;
                output
                    .write_all(b"\n")
                    .context("Failed to write trailing newline")?;
            }

            // Receive BroadcastOK are not responded to
            Payload::BroadcastOk | Payload::ReadOk { .. } | Payload::TopologyOk => {}
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, BroadcastNode, _>(());

    Ok(())
}
