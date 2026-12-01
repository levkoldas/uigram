//! Received cards preserve attribution separately from the sender of a message.
use crate::model::{Contact, UserId, Venue};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ReceivedCard {
    Location(crate::location::Received),
    Contact {
        contact: Contact,
        /// Telegram's associated user, when supplied. Sharing a contact does not
        /// prove that the sender owns its phone number or grant access to this user.
        user: Option<UserId>,
    },
    Venue {
        venue: Venue,
        /// The exact native provider tuple, including providers not understood by
        /// the outgoing shared model. HTTP cards have no native provider tuple.
        native_provider: Option<NativeVenueProvider>,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeVenueProvider {
    pub name: String,
    pub id: String,
    pub kind: String,
}
impl std::fmt::Debug for NativeVenueProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeVenueProvider")
            .finish_non_exhaustive()
    }
}
