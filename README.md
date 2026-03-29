# Ferrum

Ferrum is a lightweight and secure TUI-based chatting program written in rust. It provides encrypted communication using AES-256 without requiring key-exchange, focusing on security and simplicity.

## Features

### Server
 - Supports unicast and broadcasting of packets.
 - No server side decryption.
 - Client verification using hmac handshake.
 - Server drops connection if hmac handshake failed

### Client
 - Terminal interface
 - Encrypts using AES-256
 - Drops packet if HMAC-verification of packet failed (Spoofed packets)


## Usage

```bash
cargo build --release

// Server
./target/debug/Ferrum

// Client
./target/debug/client
```
