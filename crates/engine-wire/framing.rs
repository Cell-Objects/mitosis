use std::io::Read;
use std::io::Write;

use prost::bytes::Bytes;
use prost::Message;

pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

pub const FRAME_HEADER_LEN: usize = 4;

#[derive(Debug)]
pub enum FrameError {
    Io(std::io::Error),
    TooLarge { len: usize },
    Decode(prost::DecodeError),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "frame I/O failed: {error}"),
            Self::TooLarge { len } => write!(
                f,
                "frame of {len} bytes exceeds the {MAX_FRAME_LEN}-byte limit"
            ),
            Self::Decode(error) => write!(f, "frame payload did not decode: {error}"),
        }
    }
}

impl std::error::Error for FrameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::TooLarge { .. } => None,
            Self::Decode(error) => Some(error),
        }
    }
}

impl From<std::io::Error> for FrameError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn write_frame<M: Message, W: Write>(writer: &mut W, message: &M) -> Result<(), FrameError> {
    let len = message.encoded_len();
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge { len });
    }
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + len);
    frame.extend_from_slice(&(len as u32).to_be_bytes());
    message.encode_raw(&mut frame);
    writer.write_all(&frame)?;
    Ok(())
}

pub fn read_frame<M: Message + Default, R: Read>(reader: &mut R) -> Result<Option<M>, FrameError> {
    read_payload(reader)?
        .map(|payload| M::decode(payload).map_err(FrameError::Decode))
        .transpose()
}

pub fn read_payload<R: Read>(reader: &mut R) -> Result<Option<Bytes>, FrameError> {
    let mut header = [0_u8; FRAME_HEADER_LEN];
    let mut filled = 0;
    while filled < FRAME_HEADER_LEN {
        match reader.read(&mut header[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge { len });
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload)?;
    Ok(Some(Bytes::from(payload)))
}

