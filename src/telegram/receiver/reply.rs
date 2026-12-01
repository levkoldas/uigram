use super::{Client, RecoveryResult, TransportError, io, read_error, tl};
use tl::{Deserializable, Identifiable, RemoteCall};

const MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;
// The request limits don't account for every other update or peer row.
pub(super) const MAX_BATCH_ROWS: usize = 16_384;

pub(super) async fn difference(
    client: &Client,
    request: &tl::functions::updates::GetDifference,
) -> RecoveryResult<tl::enums::updates::Difference> {
    invoke(client, request).await
}

pub(super) async fn channel_difference(
    client: &Client,
    request: &tl::functions::updates::GetChannelDifference,
) -> RecoveryResult<tl::enums::updates::ChannelDifference> {
    invoke(client, request).await
}

async fn invoke<R: RemoteCall>(client: &Client, request: &R) -> RecoveryResult<R::Return>
where
    R::Return: Body,
{
    let Reply(value) = io::invoke_reply::<Reply<R::Return>, _>(client, request, None)
        .await
        .map_err(read_error)?;
    value.ok_or_else(|| {
        TransportError::Uncertain("malformed or oversized native update recovery response".into())
            .into()
    })
}

struct Reply<T>(Option<T>);

impl<T: Body> Deserializable for Reply<T> {
    fn from_bytes(bytes: &[u8]) -> tl::deserialize::Result<Self> {
        // Grammers supplies the already decompressed body by reference. Cap it
        // before decoding; neither framing nor row limits require a wire copy.
        if bytes.len() > MAX_REPLY_BYTES {
            return Ok(Self(None));
        }
        let mut cursor = tl::Cursor::from_slice(bytes);
        let reply = Self::deserialize(&mut cursor)?;
        Ok(if cursor.pos() == bytes.len() {
            reply
        } else {
            Self(None)
        })
    }

    fn deserialize(cursor: &mut tl::Cursor<'_>) -> tl::deserialize::Result<Self> {
        Ok(Self(T::decode(&mut Page {
            cursor,
            remaining: MAX_BATCH_ROWS,
        })))
    }
}

struct Page<'a, 'b> {
    cursor: &'a mut tl::Cursor<'b>,
    remaining: usize,
}

impl Page<'_, '_> {
    fn row<T: Deserializable>(&mut self) -> Option<T> {
        T::deserialize(self.cursor).ok()
    }

    fn vector<T: Deserializable>(&mut self) -> Option<Vec<T>> {
        let count = io::boxed_vector_count(self.cursor)?;
        self.remaining = self.remaining.checked_sub(count)?;
        // Don't reserve based on the header: a short reply may have no rows.
        let mut result = Vec::new();
        for _ in 0..count {
            result.push(self.row()?);
        }
        Some(result)
    }
}

trait Body: Sized {
    fn decode(page: &mut Page<'_, '_>) -> Option<Self>;
}

impl Body for tl::enums::updates::Difference {
    fn decode(page: &mut Page<'_, '_>) -> Option<Self> {
        use tl::types::updates as T;
        let kind = page.row::<u32>()?;
        match kind {
            T::DifferenceEmpty::CONSTRUCTOR_ID => page.row().map(Self::Empty),
            T::DifferenceTooLong::CONSTRUCTOR_ID => page.row().map(Self::TooLong),
            T::Difference::CONSTRUCTOR_ID | T::DifferenceSlice::CONSTRUCTOR_ID => {
                let new_messages = page.vector()?;
                let new_encrypted_messages = page.vector()?;
                let other_updates = page.vector()?;
                let chats = page.vector()?;
                let users = page.vector()?;
                let state = page.row()?;
                Some(if kind == T::Difference::CONSTRUCTOR_ID {
                    Self::Difference(T::Difference {
                        new_messages,
                        new_encrypted_messages,
                        other_updates,
                        chats,
                        users,
                        state,
                    })
                } else {
                    Self::Slice(T::DifferenceSlice {
                        new_messages,
                        new_encrypted_messages,
                        other_updates,
                        chats,
                        users,
                        intermediate_state: state,
                    })
                })
            }
            _ => None,
        }
    }
}

impl Body for tl::enums::updates::ChannelDifference {
    fn decode(page: &mut Page<'_, '_>) -> Option<Self> {
        use tl::types::updates as T;
        match page.row::<u32>()? {
            T::ChannelDifferenceEmpty::CONSTRUCTOR_ID => page.row().map(Self::Empty),
            T::ChannelDifference::CONSTRUCTOR_ID => {
                let flags = page.row::<u32>()?;
                let pts = page.row()?;
                Some(Self::Difference(T::ChannelDifference {
                    r#final: flags & 1 != 0,
                    pts,
                    timeout: if flags & 2 != 0 {
                        Some(page.row()?)
                    } else {
                        None
                    },
                    new_messages: page.vector()?,
                    other_updates: page.vector()?,
                    chats: page.vector()?,
                    users: page.vector()?,
                }))
            }
            T::ChannelDifferenceTooLong::CONSTRUCTOR_ID => {
                let flags = page.row::<u32>()?;
                Some(Self::TooLong(T::ChannelDifferenceTooLong {
                    r#final: flags & 1 != 0,
                    timeout: if flags & 2 != 0 {
                        Some(page.row()?)
                    } else {
                        None
                    },
                    dialog: page.row()?,
                    messages: page.vector()?,
                    chats: page.vector()?,
                    users: page.vector()?,
                }))
            }
            _ => None,
        }
    }
}
