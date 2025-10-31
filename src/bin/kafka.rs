use anyhow::Context;
use std::{collections::HashMap, io::StdoutLock};
use straumen::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Payload {
    Send {
        key: String,
        msg: usize,
    },
    SendOk {
        offset: usize,
    },
    Poll {
        offsets: HashMap<String, usize>,
    },
    PollOk {
        msgs: HashMap<String, Vec<Vec<usize>>>,
    },
    CommitOffsets {
        offsets: HashMap<String, usize>,
    },
    CommitOffsetsOk,
    ListCommittedOffsets {
        keys: Vec<String>,
    },
    ListCommittedOffsetsOk {
        offsets: HashMap<String, usize>,
    },
}

struct KafkaNode {
    node: String,
    id: usize,
    // global state even for node
    data: HashMap<String, Vec<usize>>,
    committed_offsets: HashMap<String, usize>,
}

impl Node<(), Payload> for KafkaNode {
    fn from_init(
        _state: (),
        init: Init,
        _tx: std::sync::mpsc::Sender<Event<Payload>>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(Self {
            node: init.node_id,
            id: 1,
            // Local pre-allocating hashsets for other nodes
            data: HashMap::new(),
            committed_offsets: HashMap::new(),
        })
    }
    fn step(&mut self, input: Event<Payload>, output: &mut StdoutLock) -> anyhow::Result<()> {
        match input {
            Event::Message(input) => {
                let mut reply = input.into_reply(Some(&mut self.id));
                match reply.body.payload {
                    // Send msg
                    Payload::Send { key, msg } => {
                        let x = self.data.entry(key).or_default();
                        x.push(msg);
                        reply.body.payload = Payload::SendOk {
                            offset: x.len() - 1,
                        };

                        reply.send(&mut *output).context("reply to broadcast")?;
                    }
                    Payload::Poll { offsets } => {
                        let mut msgs: HashMap<String, Vec<Vec<usize>>> = HashMap::new();

                        for (key, offset) in offsets {
                            if let Some(v) = self.data.get(&key) {
                                let response: Vec<Vec<usize>> = v
                                    .iter()
                                    .enumerate()
                                    .filter(|(id, _)| *id >= offset)
                                    .map(|(id, val)| vec![id, *val])
                                    .take(10)
                                    .collect();

                                msgs.insert(key, response);
                            }
                        }

                        reply.body.payload = Payload::PollOk { msgs };

                        reply.send(&mut *output).context("reply to read")?;
                    }

                    Payload::CommitOffsets { offsets } => {
                        for (key, offset) in offsets {
                            self.committed_offsets
                                .entry(key)
                                .and_modify(|curr| *curr = (*curr).max(offset))
                                .or_insert(offset);
                        }

                        reply.body.payload = Payload::CommitOffsetsOk;

                        reply
                            .send(&mut *output)
                            .context("reply to commit offsets")?;
                    }
                    Payload::ListCommittedOffsets { keys } => {
                        let mut offsets = HashMap::new();

                        for key in keys {
                            if let Some(v) = self.committed_offsets.get(&key) {
                                offsets.insert(key, *v);
                            }
                        }

                        reply.body.payload = Payload::ListCommittedOffsetsOk { offsets };

                        reply
                            .send(&mut *output)
                            .context(format!("reply to list committed offsets, {}", self.node))?;
                    }

                    // The following are not responded to
                    Payload::SendOk { .. }
                    | Payload::PollOk { .. }
                    | Payload::CommitOffsetsOk
                    | Payload::ListCommittedOffsetsOk { .. } => {}
                }
            }
            // No gossip
            Event::Gossip(..) => {}
            Event::EOF => {}
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, KafkaNode, _, _>(());

    Ok(())
}
