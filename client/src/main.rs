use tokio::net::{tcp::{OwnedReadHalf, OwnedWriteHalf}, TcpStream};
use utils::{PacketKind, Packet};
use std::sync::OnceLock;
use std::io::{Result, Write};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ADDRS: &str = "127.0.0.1:8080";
static KEY: OnceLock<[u8; 32]> = OnceLock::new();

#[tokio::main]
async fn main() -> Result<()> {
    let stream = TcpStream::connect(ADDRS).await?;

    let username = utils::fgets("Enter your username: ");

    let _ = KEY.set(utils::hash(utils::fgets("Enter your password: ")));

    let nonce = utils::get_nonce();
    let x = utils::encode_data(&nonce);
    println!("{}", x.len());

    let enc_username = format!(
        "{}{}",
        x,
        utils::encrypt(KEY.get().unwrap(), &username, &nonce).unwrap(),
    );

    let mut packet = Packet::new(&enc_username, "SERVER");
    packet.set_kind(PacketKind::LOGIN);
    let syn_packet = packet.serialize();

    let (reader, mut writer) = stream.into_split();

    writer.write_all(&syn_packet).await?;

    tokio::spawn(async move {
        handle_server(reader).await;
    });

    handle_write(writer, enc_username, username).await;

    Ok(())
}

async fn handle_write(mut writer: OwnedWriteHalf, enc_username: String, username: String) {
    let stdin = tokio::io::stdin();
    let mut reader = tokio::io::BufReader::new(stdin);
    let mut line = String::new();

    loop {
        print!("\r{}: ", username.trim());
        let _ = std::io::stdout().flush();

        line.clear();
        use tokio::io::AsyncBufReadExt;
        if reader.read_line(&mut line).await.unwrap() == 0 {
            break;
        }

        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        /* TODO: handle private message */

        let mut packet = Packet::new(&enc_username, "SERVER");
        packet.set_kind(PacketKind::MESSAGE);
        packet.set_data(KEY.get().unwrap(), line);

        let pkt = packet.serialize();

        if let Err(err) = writer.write_all(&pkt).await {
            eprintln!("[!] Error: {err}");
            break;
        }
    }
}

async fn handle_server(mut reader: OwnedReadHalf) {
    let mut buffer = [0u8; 4096];
    loop {
        let size = match reader.read(&mut buffer).await {
            Ok(0) => return,
            Ok(n) => n,
            Err(err) => {
                eprintln!("[!] Error: {err}");
                return;
            }
        };

        let packet = Packet::deserialize(&buffer[..size]).unwrap();

        match packet.get_kind() {
            PacketKind::MESSAGE => {
                let data = match packet.decrypt_pkt(KEY.get().unwrap()) {
                    Ok(x) => x,
                    Err(err) => {
                        eprintln!("Error: {err}");
                        return;
                    }
                };

                let (hour, minute) = {
                    let time = packet.time() % (24 * 3600);
                    let hours = time / 3600;
                    let minute = (time % 3600) / 60;
                    (hours, minute)
                };

                println!("\r[{}:{}] {} {}",
                    hour, minute,
                    dec_username(packet.sender()).unwrap_or("guest".to_string()),
                    data
                );

            },

            PacketKind::PRIVATE => {
                let data = match packet.decrypt_pkt(KEY.get().unwrap()) {
                    Ok(x) => x,
                    Err(err) => {
                        eprintln!("Error: {err}");
                        return;
                    }
                };

                let (hour, minute) = {
                    let time = packet.time() % (24 * 3600);
                    let hours = time / 3600;
                    let minute = (time % 3600) / 60;
                    (hours, minute)
                };

                println!("\r[{}:{}] {}(private) {}",
                    hour, minute,
                    dec_username(packet.sender()).unwrap_or("guest".to_string()),
                    data
                );
            },

            PacketKind::SERVER => {
                let (hour, minute) = {
                    let time = packet.time() % (24 * 3600);
                    let hours = time / 3600;
                    let minute = (time % 3600) / 60;
                    (hours, minute)
                };

                println!("\r[{}:{}] {} {}",
                    hour, minute,
                    packet.sender(),
                    packet.data()
                );
            },

            PacketKind::JOIN | PacketKind::LEFT => {
                let (hour, minute) = {
                    let time = packet.time() % (24 * 3600);
                    let hours = time / 3600;
                    let minute = (time % 3600) / 60;
                    (hours, minute)
                };

                println!("\r[{}:{}] {} {}",
                    hour, minute,
                    dec_username(packet.sender()).unwrap_or("guest".to_string()),
                    packet.data()
                );
            },

            _ => {}
        }
    }
}

fn dec_username(username: String) -> Option<String> {
    if username.len() < 24 {
        eprintln!("[!] Error: Length of username is {}", username.len());
        return None;
    }

    let (nonce, name) = username.split_at(24);
    let key = KEY.get().unwrap();

    let nonce_bytes = utils::decode_data(nonce)
        .map_err(|e| format!("Bad nonce: {e}")).unwrap();

    utils::decrypt(key, &name, &nonce_bytes).ok()
}

#[allow(dead_code)]
async fn user_list(data: String) -> Vec<String> {
    data
        .split("\t")
        .filter_map(|x| {
            if x.len() < 24 {
                eprintln!("[!] Error: Length of username is {}", x.len());
                return None;
            }

            let (nonce, data) = x.split_at(24);
            let nonce = utils::decode_data(nonce).unwrap();
            Some(utils::decrypt(KEY.get().unwrap(), data, &nonce).unwrap())
        }).collect()
}
