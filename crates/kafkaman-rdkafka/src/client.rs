//! The Kafka client of an ingester, and the records it still has to go back to.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::Offset;
use tokio::sync::oneshot;

#[cfg(feature = "internal-hooks")]
use crate::hooks::SeekObserver;
use crate::{Error, Result};

/// A topic and one of its partitions.
type Partition = (String, i32);

/// The client moves past a record the moment it hands it out, whatever becomes
/// of it: the next `recv` gives the one behind it, and *that* one's commit
/// acknowledges both. So a record that was not acknowledged is owed, and the
/// client goes back to it before it receives anything else.
pub(crate) struct Client {
    pub(crate) consumer: StreamConsumer,
    /// The offset to go back to, by partition.
    owed: Mutex<BTreeMap<Partition, i64>>,
    /// Held by the thread that goes back. A caller who stops waiting leaves its
    /// thread at it; the next one waits for that thread and starts no second.
    going_back: Arc<tokio::sync::Mutex<()>>,
    #[cfg(feature = "internal-hooks")]
    pub(crate) seek_observer: Mutex<Option<Box<SeekObserver>>>,
}

impl Client {
    /// Going back is a word between two threads of this process, never the
    /// broker. The limit is for a client that is shutting down.
    const SEEK_TIMEOUT: Duration = Duration::from_secs(1);

    pub(crate) fn new(consumer: StreamConsumer) -> Self {
        Self {
            consumer,
            owed: Mutex::default(),
            going_back: Arc::default(),
            #[cfg(feature = "internal-hooks")]
            seek_observer: Mutex::default(),
        }
    }

    /// Note a record that was taken and not acknowledged. Asks nothing of the
    /// client, so that a dropped future costs its executor nothing.
    pub(crate) fn owe(&self, topic: &str, partition: i32, offset: i64) {
        locked(&self.owed)
            .entry((topic.to_owned(), partition))
            .and_modify(|owed| *owed = offset.min(*owed))
            .or_insert(offset);
    }

    fn owes(&self) -> bool {
        !locked(&self.owed).is_empty()
    }

    /// Go back to every record that is owed.
    ///
    /// The client answers from a thread of its own, which may be late without
    /// any bound. So it is asked on a thread outside the runtime: one of the
    /// runtime's blocking threads would hold up the host's shutdown until the
    /// answer came. The same goes for closing the client, which falls to this
    /// thread when its caller is gone.
    pub(crate) async fn go_back(self: &Arc<Self>) -> Result<()> {
        if !self.owes() {
            return Ok(());
        }
        let alone = Arc::clone(&self.going_back).lock_owned().await;
        let client = Arc::clone(self);
        let (done, answer) = oneshot::channel();
        std::thread::Builder::new()
            .name("kafkaman-go-back".to_owned())
            .spawn(move || {
                let settled = client.settle();
                // Before the answer, so that a caller who waited is the one who
                // holds the client.
                drop((alone, client));
                let _ = done.send(settled);
            })
            .map_err(|err| KafkaError::Seek(err.to_string()))?;
        // Without an answer the thread panicked. What is owed stays so.
        answer
            .await
            .map_err(|err| KafkaError::Seek(err.to_string()))?
    }

    fn settle(&self) -> Result<()> {
        loop {
            // Read again each time: whoever was here before may have settled it.
            let next = locked(&self.owed)
                .first_key_value()
                .map(|(partition, offset)| (partition.clone(), *offset));
            let Some((at, offset)) = next else {
                return Ok(());
            };
            if let Err(source) = self.seek(&at, offset) {
                if self.holds(&at) {
                    return Err(Error::CannotGoBack {
                        partition: at.1,
                        offset,
                        source: Box::new(source),
                    });
                }
            }
            locked(&self.owed).remove(&at);
        }
    }

    fn seek(&self, (topic, partition): &Partition, offset: i64) -> Result<(), KafkaError> {
        #[cfg(feature = "internal-hooks")]
        if let Some(observer) = &*locked(&self.seek_observer) {
            if !observer(*partition, offset) {
                return Err(KafkaError::Seek("refused by the observer".to_owned()));
            }
        }
        let to = Offset::Offset(offset);
        self.consumer
            .seek(topic, *partition, to, Self::SEEK_TIMEOUT)
    }

    /// Whether the partition is still this member's.
    ///
    /// One that was taken away cannot be moved and need not be: whoever holds it
    /// next starts from the committed offset, which is the owed record or an
    /// earlier one. An assignment the group has already given up still reads as
    /// held until `recv` is told, and nothing is received while a record is
    /// owed, so that is asked for by itself.
    fn holds(&self, (topic, partition): &Partition) -> bool {
        !self.consumer.assignment_lost()
            && self.consumer.assignment().map_or(true, |held| {
                held.find_partition(topic, *partition).is_some()
            })
    }
}

/// None of these mutexes guards an invariant a panic could break halfway.
pub(crate) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use rdkafka::{ClientConfig, TopicPartitionList};

    use super::*;

    const TOPIC: &str = "orders";

    /// Nobody listens there, and none of these tests needs anybody to.
    fn client() -> Client {
        let consumer = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "nobody")
            .create()
            .unwrap();
        Client::new(consumer)
    }

    fn assign(client: &Client, from: Offset) {
        let mut held = TopicPartitionList::new();
        held.add_partition_offset(TOPIC, 0, from).unwrap();
        client.consumer.assign(&held).unwrap();
    }

    #[tokio::test]
    async fn the_earliest_record_of_a_partition_is_owed() {
        let client = client();
        for offset in [6, 5, 7] {
            client.owe(TOPIC, 0, offset);
        }
        client.owe(TOPIC, 1, 9);
        let owed: Vec<_> = locked(&client.owed).values().copied().collect();
        assert_eq!(owed, [5, 9]);
    }

    /// The client has the partition and waits for its committed offset, which
    /// nobody tells it: a seek is refused for real.
    #[tokio::test]
    async fn a_record_stays_owed_while_the_client_cannot_go_back_to_it() {
        let client = client();
        assign(&client, Offset::Stored);
        client.owe(TOPIC, 0, 5);
        for _ in 0..2 {
            assert!(matches!(
                client.settle(),
                Err(Error::CannotGoBack {
                    partition: 0,
                    offset: 5,
                    ..
                })
            ));
            assert!(client.owes());
        }
        assign(&client, Offset::Offset(8));
        client.settle().unwrap();
        assert!(!client.owes());
    }

    #[tokio::test]
    async fn a_partition_that_was_taken_away_owes_nothing() {
        let client = client();
        client.owe(TOPIC, 0, 5);
        client.settle().unwrap();
        assert!(!client.owes());
    }

    /// A client that does not answer must cost the host nothing when it ends.
    #[cfg(feature = "internal-hooks")]
    #[test]
    fn a_runtime_ends_while_going_back_is_still_blocked() {
        let blocked = Duration::from_secs(5);
        let host = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let begun = std::time::Instant::now();
        let asked = host.block_on(async {
            let client = Arc::new(client());
            let (asked, was_asked) = std::sync::mpsc::channel();
            *locked(&client.seek_observer) = Some(Box::new(move |_, _| {
                let _ = asked.send(());
                std::thread::sleep(blocked);
                true
            }));
            client.owe(TOPIC, 0, 5);
            // The second caller waits for the first one's thread.
            for _ in 0..2 {
                let given_up = Duration::from_millis(200);
                tokio::time::timeout(given_up, client.go_back())
                    .await
                    .unwrap_err();
            }
            was_asked
        });
        drop(host);
        assert!(begun.elapsed() < blocked / 2, "{:?}", begun.elapsed());
        assert_eq!(asked.try_iter().count(), 1, "one thread at a time");
    }
}
