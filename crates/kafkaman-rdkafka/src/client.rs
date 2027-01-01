//! The Kafka client of an ingester, and the records it still has to go back to.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::Offset;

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
    /// Held while going back. A caller who stops waiting leaves its thread at
    /// it, and the next caller's must not overtake that one.
    going_back: Mutex<()>,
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
            going_back: Mutex::default(),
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

    pub(crate) fn owes(&self) -> bool {
        !locked(&self.owed).is_empty()
    }

    /// Go back to every record that is owed. Blocks: the client answers from a
    /// thread of its own, which may be late.
    pub(crate) fn go_back(&self) -> Result<()> {
        let _one = locked(&self.going_back);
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
                client.go_back(),
                Err(Error::CannotGoBack {
                    partition: 0,
                    offset: 5,
                    ..
                })
            ));
            assert!(client.owes());
        }
        assign(&client, Offset::Offset(8));
        client.go_back().unwrap();
        assert!(!client.owes());
    }

    #[tokio::test]
    async fn a_partition_that_was_taken_away_owes_nothing() {
        let client = client();
        client.owe(TOPIC, 0, 5);
        client.go_back().unwrap();
        assert!(!client.owes());
    }
}
