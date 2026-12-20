//! Length-prefixed binary wire format for peer RPC and the client
//! protocol (same listener). No authentication or encryption: run
//! only on a trusted network (see `docs/CONSENSUS_HA.md`).
//!
//! Frame: `[len u32 BE][payload]`, payload starts with a tag byte.
//! All integers are big-endian. Decoders bounds-check every field
//! and reject oversized frames.

use crate::{Entry, NodeId};
use std::io::{Read, Write};

pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rpc {
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        leader_commit: u64,
        entries: Vec<Entry>,
    },
    ClientWrite {
        command: Vec<u8>,
        forwarded: bool,
    },
    ClientRead {
        command: Vec<u8>,
        forwarded: bool,
    },
    Status,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcResponse {
    Vote {
        term: u64,
        granted: bool,
    },
    Append {
        term: u64,
        success: bool,
        conflict_index: u64,
        conflict_term: u64,
    },
    /// Client write/read result: `Ok(bytes)` or `Err(message)`, plus
    /// the current leader hint when known (for not-leader errors).
    Client {
        result: Result<Vec<u8>, String>,
        leader_hint: Option<NodeId>,
    },
    Status(String),
}

struct Writer(Vec<u8>);
impl Writer {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn bytes(&mut self, v: &[u8]) {
        self.u32(v.len() as u32);
        self.0.extend_from_slice(v);
    }
    fn bool(&mut self, v: bool) {
        self.u8(if v { 1 } else { 0 });
    }
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.pos + n > self.data.len() {
            return Err("truncated frame".to_string());
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.u32()? as usize;
        if len > MAX_FRAME_BYTES {
            return Err("field too large".to_string());
        }
        Ok(self.take(len)?.to_vec())
    }
    fn bool(&mut self) -> Result<bool, String> {
        Ok(self.u8()? != 0)
    }
    fn done(&self) -> Result<(), String> {
        if self.pos != self.data.len() {
            return Err("trailing bytes in frame".to_string());
        }
        Ok(())
    }
}

pub fn encode_rpc(rpc: &Rpc) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    match rpc {
        Rpc::RequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            w.u8(1);
            w.u64(*term);
            w.u64(*candidate_id);
            w.u64(*last_log_index);
            w.u64(*last_log_term);
        }
        Rpc::AppendEntries {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            leader_commit,
            entries,
        } => {
            w.u8(2);
            w.u64(*term);
            w.u64(*leader_id);
            w.u64(*prev_log_index);
            w.u64(*prev_log_term);
            w.u64(*leader_commit);
            w.u32(entries.len() as u32);
            for entry in entries {
                w.u64(entry.term);
                w.u64(entry.index);
                w.bytes(&entry.command);
            }
        }
        Rpc::ClientWrite { command, forwarded } => {
            w.u8(3);
            w.bool(*forwarded);
            w.bytes(command);
        }
        Rpc::ClientRead { command, forwarded } => {
            w.u8(4);
            w.bool(*forwarded);
            w.bytes(command);
        }
        Rpc::Status => w.u8(5),
    }
    w.0
}

pub fn decode_rpc(data: &[u8]) -> Result<Rpc, String> {
    let mut r = Reader { data, pos: 0 };
    let rpc = match r.u8()? {
        1 => Rpc::RequestVote {
            term: r.u64()?,
            candidate_id: r.u64()?,
            last_log_index: r.u64()?,
            last_log_term: r.u64()?,
        },
        2 => {
            let term = r.u64()?;
            let leader_id = r.u64()?;
            let prev_log_index = r.u64()?;
            let prev_log_term = r.u64()?;
            let leader_commit = r.u64()?;
            let count = r.u32()? as usize;
            if count > 1_000_000 {
                return Err("too many entries in frame".to_string());
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(Entry {
                    term: r.u64()?,
                    index: r.u64()?,
                    command: r.bytes()?,
                });
            }
            Rpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                leader_commit,
                entries,
            }
        }
        3 => Rpc::ClientWrite {
            forwarded: r.bool()?,
            command: r.bytes()?,
        },
        4 => Rpc::ClientRead {
            forwarded: r.bool()?,
            command: r.bytes()?,
        },
        5 => Rpc::Status,
        tag => return Err(format!("unknown rpc tag {tag}")),
    };
    r.done()?;
    Ok(rpc)
}

pub fn encode_response(resp: &RpcResponse) -> Vec<u8> {
    let mut w = Writer(Vec::new());
    match resp {
        RpcResponse::Vote { term, granted } => {
            w.u8(1);
            w.u64(*term);
            w.bool(*granted);
        }
        RpcResponse::Append {
            term,
            success,
            conflict_index,
            conflict_term,
        } => {
            w.u8(2);
            w.u64(*term);
            w.bool(*success);
            w.u64(*conflict_index);
            w.u64(*conflict_term);
        }
        RpcResponse::Client {
            result,
            leader_hint,
        } => {
            w.u8(3);
            match leader_hint {
                Some(id) => {
                    w.bool(true);
                    w.u64(*id);
                }
                None => w.bool(false),
            }
            match result {
                Ok(bytes) => {
                    w.bool(true);
                    w.bytes(bytes);
                }
                Err(message) => {
                    w.bool(false);
                    w.bytes(message.as_bytes());
                }
            }
        }
        RpcResponse::Status(text) => {
            w.u8(4);
            w.bytes(text.as_bytes());
        }
    }
    w.0
}

pub fn decode_response(data: &[u8]) -> Result<RpcResponse, String> {
    let mut r = Reader { data, pos: 0 };
    let resp = match r.u8()? {
        1 => RpcResponse::Vote {
            term: r.u64()?,
            granted: r.bool()?,
        },
        2 => RpcResponse::Append {
            term: r.u64()?,
            success: r.bool()?,
            conflict_index: r.u64()?,
            conflict_term: r.u64()?,
        },
        3 => {
            let leader_hint = if r.bool()? { Some(r.u64()?) } else { None };
            let ok = r.bool()?;
            let payload = r.bytes()?;
            let result = if ok {
                Ok(payload)
            } else {
                Err(String::from_utf8_lossy(&payload).into_owned())
            };
            RpcResponse::Client {
                result,
                leader_hint,
            }
        }
        4 => RpcResponse::Status(String::from_utf8_lossy(&r.bytes()?).into_owned()),
        tag => return Err(format!("unknown response tag {tag}")),
    };
    r.done()?;
    Ok(resp)
}

pub fn write_frame(stream: &mut impl Write, payload: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

pub fn read_frame(stream: &mut impl Read) -> Result<Vec<u8>, String> {
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .map_err(|e| format!("read frame header: {e}"))?;
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(format!("frame too large: {len} bytes"));
    }
    let mut payload = vec![0u8; len];
    stream
        .read_exact(&mut payload)
        .map_err(|e| format!("read frame payload: {e}"))?;
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_round_trip() {
        let rpcs = vec![
            Rpc::RequestVote {
                term: 3,
                candidate_id: 2,
                last_log_index: 10,
                last_log_term: 2,
            },
            Rpc::AppendEntries {
                term: 3,
                leader_id: 1,
                prev_log_index: 9,
                prev_log_term: 2,
                leader_commit: 8,
                entries: vec![
                    Entry {
                        term: 3,
                        index: 10,
                        command: b"INSERT INTO t VALUES (1)".to_vec(),
                    },
                    Entry {
                        term: 3,
                        index: 11,
                        command: Vec::new(),
                    },
                ],
            },
            Rpc::ClientWrite {
                command: b"CREATE TABLE t (id BIGINT)".to_vec(),
                forwarded: true,
            },
            Rpc::ClientRead {
                command: b"SELECT 1".to_vec(),
                forwarded: false,
            },
            Rpc::Status,
        ];
        for rpc in rpcs {
            assert_eq!(decode_rpc(&encode_rpc(&rpc)).unwrap(), rpc);
        }
        let resps = vec![
            RpcResponse::Vote {
                term: 3,
                granted: true,
            },
            RpcResponse::Append {
                term: 3,
                success: false,
                conflict_index: 5,
                conflict_term: 2,
            },
            RpcResponse::Client {
                result: Ok(b"ok".to_vec()),
                leader_hint: Some(1),
            },
            RpcResponse::Client {
                result: Err("not leader".to_string()),
                leader_hint: None,
            },
            RpcResponse::Status("id=1 role=leader".to_string()),
        ];
        for resp in resps {
            assert_eq!(decode_response(&encode_response(&resp)).unwrap(), resp);
        }
        assert!(decode_rpc(&[99]).is_err());
        assert!(decode_rpc(&[1, 0, 0]).is_err());
    }
}
