/* Imports */
use std::{
    io::Result,
    collections::HashMap,
    sync::Arc
};
use tokio::{
    net::{TcpListener, TcpStream},
    io::{AsyncReadExt, AsyncWriteExt},
    net::tcp::OwnedWriteHalf,
    sync::Mutex
};
use utils::{Packet, PacketKind};

type ThreadLock<T,G> = Arc<Mutex<HashMap<T, G>>>;

const ADDRS: &'static str = "127.0.0.1:8080";

/* TODO:
* -> Usernames will be encrypted with the same key too,
*    so names will be anon
* */

#[tokio::main]
async fn main() -> Result<()> {
    let users_list: ThreadLock<String, OwnedWriteHalf> = Arc::new(Mutex::new(HashMap::new()));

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

async fn handle_con(socket: TcpStream, users: ThreadLock<String, OwnedWriteHalf>) {
    let mut buffer = [0; 2096];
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

    /*
    for res in RESERVED {
        if res.eq_ignore_ascii_case(&username) {
            let mut ack = Packet::new("SERVER", &username);
            ack.set_data_unencrypted(&format!("'{}' is a reserved username!", username));
            let packet = ack.serialize();
            if let Err(err) = writer.write_all(&packet).await {
                eprintln!("[!] Error: {}", err);
            }
            return;
        }
    } */

    // save to the list of users
    {
        let mut clients = users.lock().await;
        if let Some(_) = clients.get(&username) {
            let mut ack = Packet::new("SERVER", &username);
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

    // send packet to everyone that user joined
    let mut join_ack = Packet::new("SERVER", "SERVER");
    join_ack.set_data_unencrypted(&format!("{} joined the chat!", &username));
    join_ack.set_kind(PacketKind::JOIN);
    broadcast(packet, users.clone()).await;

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
    left_ack.set_data_unencrypted(&format!("{} left the chat!", &username));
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
