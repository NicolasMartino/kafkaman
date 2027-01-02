//! What kafkaman's loops say, for the tests that count it.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tracing::field::{Field, Visit};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::{Context, SubscriberExt};

/// Each of the library's messages, with the error it carried.
#[derive(Clone, Debug, Default)]
pub struct Said(Arc<Mutex<Vec<(String, String)>>>);

impl Said {
    /// Hears what is said on this thread until the guard is dropped.
    pub fn listen() -> (Self, DefaultGuard) {
        let said = Self::default();
        let subscriber = tracing_subscriber::registry().with(said.clone());
        (said, tracing::subscriber::set_default(subscriber))
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, Vec<(String, String)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The errors a message carried, one for each time it was said.
    pub fn errors(&self, message: &str) -> Vec<String> {
        let said = self.lock();
        said.iter()
            .filter(|(said, _)| said == message)
            .map(|(_, error)| error.clone())
            .collect()
    }
}

#[derive(Default)]
struct Fields(BTreeMap<&'static str, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Said {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().target().starts_with("kafkaman") {
            let mut fields = Fields::default();
            event.record(&mut fields);
            let mut field = |name| fields.0.remove(name).unwrap_or_default();
            let said = (field("message"), field("error"));
            self.lock().push(said);
        }
    }
}
