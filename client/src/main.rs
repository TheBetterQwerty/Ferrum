use tokio::net::{tcp::OwnedReadHalf, TcpStream};
use utils::{PacketKind, Packet};
use std::io::Result;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ADDRS: &str = "127.0.0.1:8080";

#[tokio::main]
async fn main() -> Result<()> {
    let stream = TcpStream::connect(ADDRS).await?;
    let username = utils::fgets("Enter your username: ");
    let password = utils::hash(utils::fgets("Enter your password: "));
    let nonce = utils::get_nonce();
    let enc_username = utils::encrypt(&password, &username, &nonce).unwrap();

    let mut packet = Packet::new(&username, "SERVER");
    packet.set_kind(PacketKind::LOGIN);
    let syn_packet = packet.serialize();

    let (reader, mut writer) = stream.into_split();

    writer.write_all(&syn_packet).await?;

    tokio::spawn(async move {
        handle_server(reader, &password).await;
    });

    Ok(())
}

async fn handle_server(mut reader: OwnedReadHalf, key: &[u8]) {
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
        let data = packet.decrypt_pkt(key).unwrap();
        let (hour, minute) = {
            ((packet.time() / 3600), (packet.time() % 3600) / 60)
        };

        println!("{} {} {}:{}", packet.sender(), data, hour, minute);
    }
}
