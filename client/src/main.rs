use tokio::net::{tcp::{OwnedReadHalf, OwnedWriteHalf}, TcpStream};
use utils::{create_hmac, Packet, PacketKind};
use std::sync::OnceLock;
use std::io::{Result, Write};
use std::sync::{Arc, LazyLock};
use std::collections::HashMap;
use tokio::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ADDRS: &str = "127.0.0.1:8080";
static KEY: OnceLock<[u8; 32]> = OnceLock::new();
static LIST: LazyLock<Arc<Mutex<HashMap<String, String>>>> = LazyLock::new(|| {
    Arc::new(Mutex::new(HashMap::new()))
});

/* TODO:
* */

#[tokio::main]
async fn main() -> Result<()> {
    let stream = TcpStream::connect(ADDRS).await?;

    let username = utils::fgets("Enter your username: ");

    let _ = KEY.set(utils::hash(utils::fgets("Enter your password: ")));


    let nonce = utils::get_nonce();
    let x = utils::encode_data(&nonce);

    let enc_username = format!(
        "{}{}",
        x,
        utils::encrypt(KEY.get().unwrap(), &username, &nonce).unwrap(),
    );

    let (reader, writer) = stream.into_split();
    let writer = Arc::new(Mutex::new(writer));
    let writer_clone = Arc::clone(&writer);

    let user = enc_username.clone();

    tokio::spawn(async move {
        handle_server(reader, writer_clone, user).await;
    });

    handle_write(writer, enc_username, username).await;

    Ok(())
}

async fn handle_write(writer: Arc<Mutex<OwnedWriteHalf>>, enc_username: String, username: String) {
    let stdin = tokio::io::stdin();
    let mut reader = tokio::io::BufReader::new(stdin);
    let mut line = String::new();

    let mut packet = Packet::new(&enc_username, "SERVER");
    packet.set_kind(PacketKind::LOGIN);
    let syn_packet = packet.serialize();

    if let Err(err) = writer.lock().await.write_all(&syn_packet).await {
        eprintln!("[!] Error: {err}");
        return;
    }

    loop {
        print!("\r{}: ", username.trim());
        let _ = std::io::stdout().flush();

        line.clear();
        use tokio::io::AsyncBufReadExt;
        if reader.read_line(&mut line).await.unwrap() == 0 {
            break;
        }

        let mut line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }

        let (kind, recv);

        if line.starts_with("/p") {
            kind = PacketKind::PRIVATE;
            let data: Vec<_> = line.splitn(3, ' ').collect();
            if data.len() < 3 {
                println!("\r[?] Usage: /p <reciever> <message>"); // 0 1 2
                continue;
            }

            {
                let map = LIST.lock().await;
                recv = match map.get(data[1]).cloned() {
                    Some(x) => x,
                    None => {
                        println!("[!] Error: user doesnt exists!");
                        continue;
                    }
                };
            }

            line = data[2].to_string();
        } else {
            kind = PacketKind::MESSAGE;
            recv = String::from("SERVER");
        }

        let mut packet = Packet::new(&enc_username, &recv);
        packet.set_kind(kind);
        packet.set_data(KEY.get().unwrap(), &line);

        let pkt = packet.serialize();

        if let Err(err) = writer.lock().await.write_all(&pkt).await {
            eprintln!("[!] Error: {err}");
            break;
        }
    }
}

async fn handle_server(mut reader: OwnedReadHalf, writer: Arc<Mutex<OwnedWriteHalf>>, username: String) {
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

        let (hour, minute) = {
            let time = packet.time() % (24 * 3600);
            let hours = ((time / 3600) % 12) + 1;
            let minute = (time % 3600) / 60;
            (hours, minute)
        };


        match packet.get_kind() {
            PacketKind::MESSAGE => {
                let data = match packet.decrypt_pkt(KEY.get().unwrap()) {
                    Ok(x) => x,
                    Err(err) => {
                        eprintln!("Error: {err}");
                        return;
                    }
                };

                println!("\r[{:02}:{:02}] {}: {}",
                    hour, minute,
                    get_username(packet.sender())
                        .await
                        .unwrap_or_else(|| {
                            dec_username(packet.sender()).unwrap_or("guest".to_string())
                        }),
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

                println!("\r[{:02}:{:02}] {}(private): {}",
                    hour, minute,
                    get_username(packet.sender())
                        .await
                        .unwrap_or_else(|| {
                            dec_username(packet.sender()).unwrap_or("guest".to_string())
                        }),
                    data
                );
            },

            PacketKind::SERVER => {
                println!("\r[{:02}:{:02}] {}: {}",
                    hour, minute,
                    packet.sender(),
                    packet.data()
                );
            },

            PacketKind::JOIN => {
                println!("\r[{:02}:{:02}] [SERVER] {} {}",
                    hour, minute,
                    get_username(packet.sender())
                        .await
                        .unwrap_or_else(|| {
                            dec_username(packet.data()).unwrap_or("guest".to_string())
                        }),
                    "joined the chat!"
                );

                let mut packet = Packet::new(&username, "SERVER");
                packet.set_kind(PacketKind::USERLIST);

                if let Err(err) = writer.lock().await.write_all(&packet.serialize()).await {
                    eprintln!("[!] Error: {err}");
                    return;
                }
            },

            PacketKind::LEFT => {
                println!("\r[{:02}:{:02}] [SERVER] {} {}",
                    hour, minute,
                    get_username(packet.sender())
                        .await
                        .unwrap_or_else(|| {
                            dec_username(packet.data()).unwrap_or("guest".to_string())
                        }),
                    "left the chat!"
                );
                let mut packet = Packet::new(&username, "SERVER");
                packet.set_kind(PacketKind::USERLIST);

                if let Err(err) = writer.lock().await.write_all(&packet.serialize()).await {
                    eprintln!("[!] Error: {err}");
                    return;
                }
            },

            PacketKind::AUTH => {
                let mut ack_packet = Packet::new(&username, "SERVER");
                ack_packet.set_kind(PacketKind::AUTH);
                ack_packet.set_data_unencrypted(
                    &create_hmac(
                        KEY.get().unwrap(),
                        &packet.data()
                    )
                );

                if let Err(err) = writer.lock().await.write_all(&ack_packet.serialize()).await {
                    eprintln!("[!] Error: {err}");
                    return;
                }
            },

            PacketKind::USERLIST => {
                user_list(packet.data()).await;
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

// brutforce better than doing crypto stuff
async fn get_username(encrypted_username: String) -> Option<String> {
    let map = LIST.lock().await;

    for (username, enc_username) in map.iter() {
        if enc_username.eq(&encrypted_username) {
            return Some(username.clone());
        }
    }

    None
}

async fn user_list(data: String) {
    let mut map = LIST.lock().await;
    map.clear();

    for x in data.split("\t") {
        if x.is_empty() {
            continue;
        }

        if x.len() < 24 {
            eprintln!("[!] Error: Length of username is x{}", x.len());
            continue;
        }

        let (nonce, enc_username) = x.split_at(24);
        let nonce = utils::decode_data(nonce).unwrap();
        let username = utils::decrypt(KEY.get().unwrap(), enc_username, &nonce).unwrap();

        map.insert(username, x.to_string());
    }
}
