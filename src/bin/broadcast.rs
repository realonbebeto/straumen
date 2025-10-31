use anyhow::Context;
use rand::{prelude::*, rng};
use std::{
    collections::{HashMap, HashSet},
    io::StdoutLock,
    time::Duration,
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
        messages: HashSet<usize>,
    },
    Topology {
        topology: HashMap<String, Vec<String>>,
    },
    TopologyOk,
    Gossip {
        // Messages this node has seen
        seen: HashSet<usize>,
    },
}

enum GossipPayload {
    Gossip,
}

struct BroadcastNode {
    node: String,
    id: usize,
    // Stored messages on node
    messages: HashSet<usize>,
    // what other nodes know
    known: HashMap<String, HashSet<usize>>,
    // Immediate neighbours to this local node
    hood: Vec<String>,
}

impl Node<(), Payload, GossipPayload> for BroadcastNode {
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
                std::thread::sleep(Duration::from_millis(200));
                if tx.send(Event::Gossip(GossipPayload::Gossip)).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            node: init.node_id,
            id: 1,
            messages: HashSet::new(),
            // Local pre-allocating hashsets for other nodes
            known: init
                .node_ids
                .into_iter()
                .map(|nid| (nid, HashSet::new()))
                .collect(),
            hood: Vec::new(),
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
                    Payload::Broadcast { message } => {
                        self.messages.insert(message);
                        reply.body.payload = Payload::BroadcastOk;

                        reply.send(&mut *output).context("reply to broadcast")?;
                    }
                    Payload::Read => {
                        reply.body.payload = Payload::ReadOk {
                            messages: self.messages.clone(),
                        };

                        reply.send(&mut *output).context("reply to read")?;
                    }
                    Payload::Topology { mut topology } => {
                        reply.body.payload = Payload::TopologyOk;
                        // Removes the neighbours from the received topology message and updates them on the node
                        self.hood = topology
                            .remove(&self.node)
                            .unwrap_or_else(|| panic!("No topology given for node {}", self.node));

                        reply.send(&mut *output).context("reply to topology")?;
                    }

                    Payload::Gossip { seen } => {
                        // Update for what is known by other nodes
                        self.known
                            .get_mut(&reply.dst)
                            .expect("Got gossip from unknown node")
                            .extend(seen.iter().copied());

                        // Update what is known to self
                        self.messages.extend(seen);
                        // No reply
                    }

                    // Receive BroadcastOK are not responded to
                    Payload::BroadcastOk | Payload::ReadOk { .. } | Payload::TopologyOk => {}
                }
            }
            // Out of my(node) urge to ensure we are updated this runs every 200ms
            // When the node receives gossip from another node updates entries
            // When the node sends out a gossip it ensures only entries it knows that the destination node does not have
            Event::Gossip(payload) => match payload {
                GossipPayload::Gossip => {
                    for n in &self.hood {
                        let known_to_n = &self.known[n];
                        let (already_known, mut notify_of): (HashSet<_>, HashSet<_>) = self
                            .messages
                            .iter()
                            .copied()
                            .partition(|m| !known_to_n.contains(m));

                        //We include extra messages to let n know that we have m to stop n from sending m for eternity.
                        // Gradually, n will know what local node has reducing stuff sent each time.
                        // Putting 25(random) as default when we have 0 in the calculation
                        let extra_cap = ((20 * notify_of.len() / 100) as u32).max(25);

                        notify_of.extend(already_known.iter().filter(|_| {
                            rng().random_ratio(
                                extra_cap.min(already_known.len() as u32),
                                already_known.len() as u32,
                            )
                        }));

                        Message {
                            src: self.node.clone(),
                            dst: n.clone(),
                            body: Body {
                                id: None,
                                in_reply_to: None,
                                payload: Payload::Gossip { seen: notify_of },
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
    let _ = main_loop::<_, BroadcastNode, _, _>(());

    Ok(())
}
