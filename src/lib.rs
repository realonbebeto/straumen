use anyhow::Context;
use std::io::{BufRead, StdoutLock, Write};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Message<Payload> {
    pub src: String,
    #[serde(rename = "dest")]
    pub dst: String,
    pub body: Body<Payload>,
}

impl<Payload> Message<Payload> {
    pub fn into_reply(self, id: Option<&mut usize>) -> Self {
        Self {
            src: self.dst,
            dst: self.src,
            body: Body {
                id: id.map(|id| {
                    let mut mid = *id;
                    mid += 1;
                    mid
                }),
                in_reply_to: self.body.id,
                payload: self.body.payload,
            },
        }
    }
    pub fn send(&self, output: &mut impl Write) -> anyhow::Result<()>
    where
        Payload: serde::Serialize,
    {
        serde_json::to_writer(&mut *output, self).context("failed to serialize message")?;
        output
            .write_all(b"\n")
            .context("Failed to write trailing newline")?;

        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum Event<Payload, GossipPayload = ()> {
    Message(Message<Payload>),
    Gossip(GossipPayload),
    EOF,
}
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Body<Payload> {
    #[serde(rename = "msg_id")]
    pub id: Option<usize>,
    pub in_reply_to: Option<usize>,
    #[serde(flatten)]
    pub payload: Payload,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InitPayload {
    Init(Init),
    InitOk,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct Init {
    pub node_id: String,
    pub node_ids: Vec<String>,
}
pub trait Node<S, Payload, GossipPayload = ()> {
    fn from_init(
        state: S,
        init: Init,
        gossiper: std::sync::mpsc::Sender<Event<Payload, GossipPayload>>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized;
    fn step(
        &mut self,
        input: Event<Payload, GossipPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()>;
}

pub fn main_loop<S, N, P, GP>(init_state: S) -> anyhow::Result<()>
where
    P: serde::de::DeserializeOwned + Send + 'static,
    N: Node<S, P, GP>,
    GP: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    let stdin_init = std::io::stdin().lock();
    let mut stdin_init = stdin_init.lines();
    let mut stdout = std::io::stdout().lock();

    // reading/deserializing messages
    let init_msg: Message<InitPayload> = serde_json::from_str(
        &stdin_init
            .next()
            .expect("No init message received")
            .context("Failed to read init message from stdin")?,
    )
    .context("Init message could not be deserialized")?;

    let InitPayload::Init(init) = init_msg.body.payload else {
        panic!("First message should be init")
    };

    // Node has been initialized
    // gossip event messages triggered in channel every 200 ms
    // The tx is used to trigger gossip event messages to hood nodes
    let mut node: N =
        Node::from_init(init_state, init, tx.clone()).context("Node initialization failed")?;

    let reply = Message {
        src: init_msg.dst,
        dst: init_msg.src,
        body: Body {
            id: Some(0),
            in_reply_to: init_msg.body.id,
            payload: InitPayload::InitOk,
        },
    };

    // Init message responded to immediately
    reply.send(&mut stdout).context("reply to init")?;

    drop(stdin_init);

    // All broadcast messages read from stdin are sent down a message channel
    let jh = std::thread::spawn(move || {
        let stdin = std::io::stdin().lock();
        for line in stdin.lines() {
            let line = line.context("Maelstrom input from STDIN could not be read")?;
            let input: Message<P> = serde_json::from_str(&line)
                .context("Maelstrom input from STDIN could not be deserialized")?;

            if tx.send(Event::Message(input)).is_err() {
                return Ok::<_, anyhow::Error>(());
            }
        }

        let _ = tx.send(Event::EOF);

        Ok(())
    });

    // All broadcast messages are received and responded to sequentially by the process in step function
    for input in rx {
        // Each message is responded to
        node.step(input, &mut stdout)
            .context("Node step function failed")?;
    }

    jh.join()
        .expect("stdin thread panicked")
        .context("stdin thread err'd")?;

    Ok(())
}
