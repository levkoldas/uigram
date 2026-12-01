use std::io::{self, Write};

use serde_json::ser::Formatter;

use super::SizeWriter;

#[derive(Clone, Copy)]
struct DecimalByte {
    bytes: [u8; 4],
    len: u8,
}

// Each entry includes its leading comma. Full-width stores overlap only the
// unused tail of the preceding entry.
static DECIMAL_BYTES: [DecimalByte; 256] = {
    let mut table = [DecimalByte {
        bytes: [0; 4],
        len: 0,
    }; 256];
    let mut n = 0;
    while n < table.len() {
        let ones = b'0' + (n % 10) as u8;
        let tens = b'0' + (n / 10 % 10) as u8;
        let hundreds = b'0' + (n / 100) as u8;
        table[n] = if n >= 100 {
            DecimalByte {
                bytes: [b',', hundreds, tens, ones],
                len: 4,
            }
        } else if n >= 10 {
            DecimalByte {
                bytes: [b',', tens, ones, 0],
                len: 3,
            }
        } else {
            DecimalByte {
                bytes: [b',', ones, 0, 0],
                len: 2,
            }
        };
        n += 1;
    }
    table
};

/// Compact JSON with batched byte arrays and a no-output sizing mode.
#[derive(Default)]
pub(crate) struct JsonByteFormatter<'a>(Option<&'a SizeWriter>);

impl<'a> JsonByteFormatter<'a> {
    /// The serializer must also send its ordinary writes to this counter.
    pub(crate) fn measuring(size: &'a SizeWriter) -> Self {
        Self(Some(size))
    }

    pub(crate) fn write_byte_array_body(
        &self,
        writer: &mut (impl Write + ?Sized),
        bytes: &[u8],
    ) -> io::Result<()> {
        let Some((&first, rest)) = bytes.split_first() else {
            return Ok(());
        };
        let first = &DECIMAL_BYTES[usize::from(first)];
        let first_len = usize::from(first.len);
        if let Some(size) = self.0 {
            // Every subsequent byte needs at least its comma and one digit.
            // Reject impossible blobs without reading their bodies.
            let minimum = rest.len().saturating_mul(2).saturating_add(first_len - 1);
            size.consume(minimum)?;
            // A block adds at most 128 digits. Summing in byte lanes
            // lets the compiler vectorize the two decimal thresholds.
            for chunk in rest.chunks(64) {
                let extra = chunk
                    .iter()
                    .map(|&byte| u8::from(byte >= 10) + u8::from(byte >= 100))
                    .sum::<u8>();
                size.consume(usize::from(extra))?;
            }
            return Ok(());
        }
        writer.write_all(&first.bytes[1..first_len])?;
        let mut buffer = [0; 1024];
        for chunk in rest.chunks(buffer.len() / 4) {
            let mut len = 0;
            for &byte in chunk {
                let digits = &DECIMAL_BYTES[usize::from(byte)];
                buffer[len..len + 4].copy_from_slice(&digits.bytes);
                len += usize::from(digits.len);
            }
            writer.write_all(&buffer[..len])?;
        }
        Ok(())
    }
}

impl Formatter for JsonByteFormatter<'_> {
    fn write_byte_array<W: Write + ?Sized>(
        &mut self,
        writer: &mut W,
        bytes: &[u8],
    ) -> io::Result<()> {
        self.begin_array(writer)?;
        self.write_byte_array_body(writer, bytes)?;
        self.end_array(writer)
    }
}
