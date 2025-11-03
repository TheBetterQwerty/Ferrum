#![allow(deprecated)]
use serde::{Serialize, Deserialize};
use rand::random;
use std::time::{UNIX_EPOCH, SystemTime};
use std::io::{self, Write};
use sha2::{Sha256, Digest};
use hmac::{Hmac, Mac};
use hmac::digest::KeyInit as HmacKeyInit;
use hex::{encode, decode, FromHexError};
use aes_gcm::{
    aead::Aead, Aes256Gcm, Key, Nonce,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum PacketKind {
    LOGIN, // packet sent during login
    AUTH, // auth packet for checking user validity
    SERVER, // only for server sent messages
    PRIVATE, // only for private messages
    MESSAGE, // other messages
    JOIN, // joined chat
    LEFT, // left chat
    USERLIST, // syn and ack for userlist
    INVALID, // unknown packet
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Packet {
    time: u128,
    enc: bool,
    kind: PacketKind,
    nonce: Vec<u8>,
    data: String,
    sender: String,
    reciever: String,
    hmac: String,
}

type HmacSha256 = Hmac<Sha256>;

impl Packet {
    pub fn new(sender: &str, reciever: &str) -> Self {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("[!] Error in time!\n")
            .as_secs() as u128;

        Packet {
            time,
            enc: false,
            kind: PacketKind::INVALID,
            nonce: get_nonce(),
            data: String::new(),
            sender: sender.to_string(),
            reciever: reciever.to_string(),
            hmac: String::new(),
        }
    }

    pub fn set_data(&mut self, key: &[u8], msg: &str) {
        let mut mac = <HmacSha256 as HmacKeyInit>::new_from_slice(key).expect("[!] Error in creating hmac");
        mac.update(&self.time.to_be_bytes());
        mac.update(self.sender.as_bytes());
        mac.update(self.reciever.as_bytes());
        mac.update(&self.nonce);
        mac.update(msg.as_bytes());

        let result = mac.finalize().into_bytes();

        let enc = match encrypt(key, msg, &self.nonce) {
            Ok(x) => x,
            Err(err) => panic!("{err}")
        };

        self.enc = true;
        self.data.push_str(&enc);
        self.hmac.push_str(&encode(result));
    }

    pub fn decrypt_pkt(&self, key: &[u8]) -> Result<String, String> {
        let data = match decrypt(key, &self.data, &self.nonce) {
            Ok(x) => x,
            Err(err) => return Err(err)
        };

        let mut mac = <HmacSha256 as HmacKeyInit>::new_from_slice(key)
            .map_err(|f| f.to_string())?;

        mac.update(&self.time.to_be_bytes());
        mac.update(self.sender.as_bytes());
        mac.update(self.reciever.as_bytes());
        mac.update(&self.nonce);
        mac.update(data.as_bytes());

        let result = mac.finalize().into_bytes();

        if encode(result) == self.hmac {
            return Ok(data);
        }

        Err("Hmac doesn't Match!".to_string())
    }

    pub fn serialize(&self) -> Vec<u8> {
        let encoded = serde_json::to_string(&self);
        encoded.unwrap().into_bytes()
    }

    pub fn deserialize(data: &[u8]) -> Result<Self, String> {
        match serde_json::from_slice(data) {
            Ok(packet) => Ok(packet),
            Err(err) => Err(err.to_string())
        }
    }

    pub fn set_kind(&mut self, kind: PacketKind) {
        self.kind = kind;
    }

    pub fn get_kind(&self) -> PacketKind {
        self.kind.clone()
    }

    pub fn time(&self) -> u128 {
        self.time
    }

    pub fn sender(&self) -> String {
        self.sender.clone()
    }

    pub fn reciever(&self) -> String {
        self.reciever.clone()
    }

    pub fn encrypted(&self) -> bool {
        self.enc
    }

    pub fn data(&self) -> String {
        self.data.clone()
    }

    pub fn set_data_unencrypted(&mut self, msg: &str) {
        self.data = msg.to_string();
        self.enc = false;
    }
}

pub fn create_hmac(key: &[u8], data: &str) -> String {
    let mut mac = <HmacSha256 as HmacKeyInit>::new_from_slice(key).expect("[!] Error in creating hmac");
    mac.update(data.as_bytes());
    encode_data(mac.finalize().into_bytes())
}

pub fn get_nonce() -> Vec<u8> {
    (0..12).map(|_| { random::<u8>() }).collect()
}

pub fn encode_data<T>(data: T) -> String
where
    T: AsRef<[u8]>
{
    encode(data)
}

pub fn decode_data<T>(data: T) -> Result<Vec<u8>, FromHexError>
where
    T: AsRef<[u8]>
{
    decode(data)
}

pub fn get_color(name: &str) -> (u8, u8, u8) {
    let h = hash(name.to_string());
    let r = (h[0] % 140) + 80;
    let g = (h[1] % 140) + 80;
    let b = (h[2] % 140) + 80;
    (r, g, b)
}

pub fn hash(data: String) -> [u8; 32] {
    let sha = Sha256::digest(data.as_bytes());
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&sha);
    bytes
}

pub fn fgets(text: &str) -> String {
    print!("{}", text);
    let _ = io::stdout().flush();
    let mut data = String::new();
    io::stdin().read_line(&mut data).expect("[!] Error reading line!");
    data.trim_end().to_string()
}

pub fn encrypt(key: &[u8], data: &str, nonce: &[u8]) -> Result<String, String> {
    let key = Key::<Aes256Gcm>::from_slice(key);
    let nonce = Nonce::from_slice(nonce);
    let cipher = Aes256Gcm::new(key);

    let ciphertext = match cipher.encrypt(nonce, data.as_bytes()) {
        Ok(x) => x,
        Err(err) => return Err(err.to_string()),
    };

    Ok(encode(ciphertext))
}

pub fn decrypt(key: &[u8], data: &str, nonce: &[u8]) -> Result<String, String> {
    let key = Key::<Aes256Gcm>::from_slice(key);
    let nonce = Nonce::from_slice(nonce);
    let cipher = Aes256Gcm::new(key);

    let data = match decode(data) {
        Ok(x) => x,
        Err(err) => return Err(err.to_string())
    };

    let plaintext = match cipher.decrypt(nonce, data.as_ref()) {
        Ok(x) => x,
        Err(err) => return Err(err.to_string())
    };

    Ok(String::from_utf8_lossy(&plaintext).to_string())
}
