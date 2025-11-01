/* Imports */
use std::{
    io::Result,
    collections::HashMap,
    sync::{Arc, OnceLock}
};
use tokio::{
    net::{TcpListener, TcpStream},
    io::{AsyncReadExt, AsyncWriteExt},
    net::tcp::{OwnedWriteHalf, OwnedReadHalf},
    sync::Mutex
};
use utils::{Packet, PacketKind};

type ThreadLock<T,G> = Arc<Mutex<HashMap<T, G>>>;

const ADDRS: &'static str = "127.0.0.1:8080";
const BUFFER_SPACE: usize = 4096;
static AUTH: OnceLock<String> = OnceLock::new();
static C: OnceLock<String> = OnceLock::new();

/* TODO:
* # Potential Solution for different users logging without password
*   . on startup create a random text(C)
*   . send to first user and save the hmac it sends of that text using the real key
*   . user2 joins give same random text(C) and if it returns the same hmac then allow else kick
*
*   # Issues:
*   . if everyone leaves server doesnt remove the random key so we gotta give the same key else
*   wont work this can be solved in next patch
* */

#[tokio::main]
async fn main() -> Result<()> {
    let users_list: ThreadLock<String, OwnedWriteHalf> = Arc::new(Mutex::new(HashMap::new()));
    let _ = C.set(utils::encode_data(utils::get_nonce()));

    let stream = TcpListener::bind(ADDRS).await?;
    println!("[+] Listening on {}", ADDRS);

    loop {
        let (sock, _) = stream.accept().await?;
        let users = Arc::clone(&users_list);

        tokio::spawn(async move {
            handle_con(sock, users).await;
        });
    }
}

async fn authentication(reader: &mut OwnedReadHalf,
    writer: &mut OwnedWriteHalf, username: &str) -> bool
{
    let mut auth_packet = Packet::new("SERVER", username);
    auth_packet.set_kind(PacketKind::AUTH);
    auth_packet.set_data_unencrypted(C.get().unwrap());

    if let Err(err) = writer.write_all(&auth_packet.serialize()).await {
        eprintln!("[!] Error: {err}");
        return false;
    }

    let mut buffer = [0; BUFFER_SPACE];

    let size = match reader.read(&mut buffer).await {
        Ok(0) => return false,
        Ok(n) => n,
        Err(err) => {
            eprintln!("[!] Error: Failed to read from the socket; err = {err}!");
            return false;
        }
    };

    let ack_auth_packet = match Packet::deserialize(&buffer[..size]) {
        Ok(x) => x,
        Err(x) => {
            eprintln!("[!] Error: Deserializing {x}");
            return false;
        }
    };

    if ack_auth_packet.get_kind() != PacketKind::AUTH {
        return false;
    }

    if AUTH.get().is_none() {
        // it wasnt set before so it means that its the first user
        AUTH.set(ack_auth_packet.data()).unwrap();
        true
    } else {
        AUTH.get().unwrap().eq(&ack_auth_packet.data())
    }
}

async fn handle_con(socket: TcpStream, users: ThreadLock<String, OwnedWriteHalf>) {
    let mut buffer = [0; BUFFER_SPACE];
    let (mut reader, mut writer) = socket.into_split();

    // get the login data from the socket
    let size = match reader.read(&mut buffer).await {
        Ok(0) => return,
        Ok(n) => n,
        Err(err) => {
            eprintln!("Failed to read from socket; err = {:?}", err);
            return;
        }
    };

    let packet = match Packet::deserialize(&buffer[0..size]) {
        Ok(x) => x,
        Err(err) => {
            eprintln!("[!] Error: Deserializing the data {err}");
            return;
        }
    };

    // has to be a login packet
    if packet.get_kind() != PacketKind::LOGIN {
        return;
    }

    let username: String = packet.sender();

    if !authentication(&mut reader, &mut writer, &username).await {
        // remove the client as its a bad client
        return;
    }

    // save to the list of users
    {
        let mut clients = users.lock().await;
        if let Some(_) = clients.get(&username) {
            let mut ack = Packet::new("SERVER", &username);
            ack.set_kind(PacketKind::SERVER);
            ack.set_data_unencrypted("Username already taken!");
            let packet = ack.serialize();
            if let Err(err) = writer.write_all(&packet).await {
                eprintln!("[!] Error: {}", err);
                return;
            }
        } else {
            clients.insert(username.clone(), writer);
        }
    }

    let mut join_ack = Packet::new("SERVER", "SERVER");
    join_ack.set_data_unencrypted(&username);
    join_ack.set_kind(PacketKind::JOIN);
    broadcast(join_ack, users.clone()).await;

    loop {
        let size = match reader.read(&mut buffer).await {
            Ok(0) => break,
            Ok(x) => x,
            Err(err) => {
                eprintln!("[!] Error: {}", err);
                continue;
            }
        };

        let packet = match Packet::deserialize(&buffer[..size]) {
            Ok(pkt) => pkt,
            Err(err) => {
                eprintln!("[!] Error: {}", err);
                break;
            }
        };

        if packet.get_kind() == PacketKind::MESSAGE {
            broadcast(packet, users.clone()).await;
        } else if packet.get_kind() == PacketKind::USERLIST {
            get_user_list(&packet.sender(), users.clone()).await;
        } else if packet.get_kind() == PacketKind::PRIVATE {
            unicast(packet, users.clone()).await;
        }
    }

    // send packet to everyone that user left
    {
        let mut clients = users.lock().await;
        clients.remove(&username);
    }

    let mut left_ack = Packet::new("SERVER", "SERVER");
    left_ack.set_data_unencrypted(&username);
    left_ack.set_kind(PacketKind::LEFT);
    broadcast(left_ack, users.clone()).await;
}

async fn broadcast(packet: Packet, users: ThreadLock<String, OwnedWriteHalf>) {
    let encoded_pkt = packet.serialize();
    {
        let mut clients = users.lock().await;
        for (username, writer) in clients.iter_mut() {
            if username.eq(&packet.sender()) {
                continue;
            }
            if let Err(err) = writer.write_all(&encoded_pkt).await {
                eprintln!("[!] Error broadcasting packet: {}", err);
            }
        }
    }
}

async fn unicast(packet: Packet, users: ThreadLock<String, OwnedWriteHalf>) {
    let reciever = packet.reciever();
    {
        let mut clients = users.lock().await;
        if let Some(writer) = clients.get_mut(&reciever) {
            let encoded_pkt = packet.serialize();
            if let Err(err) = writer.write_all(&encoded_pkt).await {
                eprintln!("[!] Error unicasting packet: {}", err);
            }
        } else {
            if packet.get_kind() == PacketKind::SERVER {
                eprintln!("[!] User '{}' doesnt exists!", reciever);
                return;
            }
            let mut ack_pkt = Packet::new("SERVER", &packet.sender());
            ack_pkt.set_data_unencrypted(&format!("User '{}' doesn't exists!", reciever));
            ack_pkt.set_kind(PacketKind::SERVER);
            let enc = ack_pkt.serialize();
            if let Some(writer) = clients.get_mut(&packet.sender()) {
                if let Err(err) = writer.write_all(&enc).await {
                    eprintln!("[!] Error unicasting packet: {}", err);
                }
            }
        }
    }
}

async fn get_user_list(receiver: &str, users: ThreadLock<String, OwnedWriteHalf>) {
    let mut list = String::new();
    {
        let client = users.lock().await;
        for users in client.keys() {
            list.push_str(&users);
            list.push_str("\t");
        }
    }

    let mut packet = Packet::new("SERVER", receiver);
    packet.set_kind(PacketKind::USERLIST);
    packet.set_data_unencrypted(&list);

    unicast(packet, users).await;
}
