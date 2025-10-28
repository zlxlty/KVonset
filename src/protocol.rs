use serde::*;
use std::io::{Read, Write};

#[derive(Clone, Serialize, Deserialize, Debug)]
pub enum ClientRequest {
    Ping,
    Mput(Vec<(u16, [u8; 8])>),
    Mget(Vec<u16>),
}

impl ClientRequest {
    pub fn serialize_into<W: Write>(&self, w: W) -> Result<(), anyhow::Error> {
        bincode::serialize_into(w, self)?;
        Ok(())
    }

    pub fn deserialize_from<R: Read>(r: R) -> Result<Self, anyhow::Error> {
        let x: Self = bincode::deserialize_from(r)?;
        Ok(x)
    }

    pub fn deserialize(r: &[u8]) -> Result<Self, anyhow::Error> {
        let x: Self = bincode::deserialize(r)?;
        Ok(x)
    }
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub enum ServerResponse {
    MputOk(u16),
    Mget(Vec<(u16, Option<[u8; 8]>)>),
    Ping,
}

impl ServerResponse {
    pub fn serialize_into<W: Write>(&self, w: W) -> Result<(), anyhow::Error> {
        bincode::serialize_into(w, self)?;
        Ok(())
    }

    pub fn deserialize_from<R: Read>(r: R) -> Result<Self, anyhow::Error> {
        let x = bincode::deserialize_from(r)?;
        Ok(x)
    }

    pub fn deserialize(r: &[u8]) -> Result<Self, anyhow::Error> {
        let x = bincode::deserialize(r)?;
        Ok(x)
    }
}
