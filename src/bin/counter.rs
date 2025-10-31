use anyhow::Context;
use std::{collections::HashMap, io::StdoutLock, time::Duration};
use straumen::*;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Payload {
    Add {
        delta: usize,
    },
    AddOk,
    Read,
    ReadOk {
        value: usize,
    },
    Gossip {
        // Messages this node has seen
        value: usize,
    },
}

enum GossipPayload {
    Gossip,
}

struct CounterNode {
    node: String,
    id: usize,
    // global state even for other nodes
    counter: HashMap<String, usize>,
}

impl Node<(), Payload, GossipPayload> for CounterNode {
    fn from_init(
        _state: (),
        init: Init,
        tx: std::sync::mpsc::Sender<Event<Payload, GossipPayload>>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        std::thread::spawn(move || {
            // Generate gossip events
            // TODO - handle EOF signal
            loop {
                std::thread::sleep(Duration::from_millis(100));
                if tx.send(Event::Gossip(GossipPayload::Gossip)).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            node: init.node_id,
            id: 1,
            // Local pre-allocating hashsets for other nodes
            counter: init.node_ids.into_iter().map(|nid| (nid, 0)).collect(),
        })
    }
    fn step(
        &mut self,
        input: Event<Payload, GossipPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        match input {
            Event::Message(input) => {
                let mut reply = input.into_reply(Some(&mut self.id));
                match reply.body.payload {
                    // Broadcast message is responded to with a mirror message tagged BroadcastOk
                    Payload::Add { delta } => {
                        *self.counter.entry(self.node.clone()).or_insert(0) += delta;
                        reply.body.payload = Payload::AddOk;

                        reply.send(&mut *output).context("reply to broadcast")?;
                    }
                    Payload::Read => {
                        let sum_all = self.counter.values().sum();

                        reply.body.payload = Payload::ReadOk { value: sum_all };

                        reply.send(&mut *output).context("reply to read")?;
                    }

                    Payload::Gossip { value } => {
                        // Update for what is known by other nodes
                        let node_entry = self.counter.entry(reply.dst).or_insert(0);
                        *node_entry = (*node_entry).max(value);

                        // No reply
                    }

                    // Receive BroadcastOK are not responded to
                    Payload::AddOk | Payload::ReadOk { .. } => {}
                }
            }
            // Out of my(node) urge to ensure we are updated this runs every 200ms
            // When the node receives gossip from another node updates entries
            // When the node sends out a gossip it ensures only entries it knows that the destination node does not have
            Event::Gossip(payload) => match payload {
                GossipPayload::Gossip => {
                    let own_value = *self
                        .counter
                        .get(&self.node)
                        .context("self count should exist")?;

                    for n in self
                        .counter
                        .keys()
                        .filter(|v| **v != self.node)
                        .collect::<Vec<_>>()
                    {
                        Message {
                            src: self.node.clone(),
                            dst: n.clone(),
                            body: Body {
                                id: None,
                                in_reply_to: None,
                                payload: Payload::Gossip { value: own_value },
                            },
                        }
                        .send(&mut *output)
                        .with_context(|| format!("gossip event to: {}", n))?;
                    }
                }
            },
            Event::EOF => {}
        }

        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let _ = main_loop::<_, CounterNode, _, _>(());

    Ok(())
}
