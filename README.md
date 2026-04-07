# Ferrum

Ferrum is a lightweight and secure TUI-based chatting program written in rust. It provides encrypted communication using AES-256 without requiring key-exchange, focusing on security and simplicity.

## Demo

[Watch demo](https://github.com/user-attachments/assets/81466215-9c2a-4afe-9759-630d0d3a8520)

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

# Server
./target/release/Ferrum

# Client
./target/release/client
```
