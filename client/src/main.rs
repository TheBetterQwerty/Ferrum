use std::{error::Error, io::{self}, sync::Arc};
use ratatui::{
    Terminal, backend::CrosstermBackend, layout::{Alignment, Constraint, Direction, Layout, Rect}, style::{Color, Modifier, Style}, widgets::{Block, BorderType, Borders, List, ListItem, ListState, Paragraph, Wrap}
};
use crossterm::{
    event::{self, Event, KeyCode},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use tokio::net::{tcp::{OwnedReadHalf, OwnedWriteHalf}, TcpStream};
use std::sync::OnceLock;
use std::collections::HashMap;
use tokio::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc::{UnboundedSender, UnboundedReceiver, unbounded_channel};
use utils::{create_hmac, PacketKind, Packet};

const DEFAULT_ADDR: &str = "127.0.0.1:8080";
static KEY: OnceLock<[u8; 32]> = OnceLock::new();
static LIST: OnceLock<Arc<Mutex<HashMap<String, String>>>> = OnceLock::new();

fn get_list_singleton() -> Arc<Mutex<HashMap<String, String>>> {
    LIST.get_or_init(|| Arc::new(Mutex::new(HashMap::new()))).clone()
}

#[derive(PartialEq, Clone)]
enum Screen {
    Login,
    Chat,
    Error(String),
}

#[derive(Clone, Copy, PartialEq)]
enum Focus {
    ServerIp,
    Username,
    Password,
    LoginButton,
    ChatInput,
    ErrorOkButton,
}

struct App {
    previous_screen: Option<Screen>,
    screen: Screen,
    focus: Focus,
    server_ip: String,
    username: String,
    password: String,
    chat_input: String,
    exit: bool,
    users: Vec<String>,
    messages: Vec<String>,
    scroll_state: ListState,
    net_tx: Option<UnboundedSender<UiToNet>>,
    network_started: bool,
}

impl App {
    fn new() -> Self {
        let mut scroll_state = ListState::default();
        scroll_state.select(None);

        Self {
            previous_screen: None,
            screen: Screen::Login,
            focus: Focus::Username,
            server_ip: DEFAULT_ADDR.to_string(),
            username: String::new(),
            password: String::new(),
            chat_input: String::new(),
            exit: false,
            users: Vec::new(),
            messages: Vec::new(),
            scroll_state: scroll_state,
            net_tx: None,
            network_started: false,
        }
    }

    fn set_error(&mut self, msg: String) {
        self.previous_screen = Some(self.screen.clone());
        self.screen = Screen::Error(msg);
        self.focus = Focus::ErrorOkButton;
    }

    fn push_message(&mut self, msg: String) {
        self.messages.push(msg);
        if self.messages.len() > 200 {
            let remove = self.messages.len() - 200;
            self.messages.drain(0..remove);
        }

        self.scroll_state.select(Some(self.messages.len().saturating_sub(1)));
    }

    fn scroll_up(&mut self) {
        let i = match self.scroll_state.selected() {
            Some(i) => if i == 0 { 0 } else { i - 1 },
            None => 0
        };

        self.scroll_state.select(Some(i));
    }

    fn scroll_down(&mut self) {
        let i = match self.scroll_state.selected() {
            Some(i) => {
                if i >= self.messages.len().saturating_sub(1) {
                    i
                } else {
                    i + 1
                }
            },
            None => 0
        };

        self.scroll_state.select(Some(i));
    }

    fn set_users(&mut self, users: Vec<String>) {
        self.users = users;
    }
}

enum NetToUi {
    Message(String),
    UserList(Vec<String>),
    Error(String),
    ServerInfo(String),
}

enum UiToNet {
    SendLine(String),
    Quit,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _ = get_list_singleton();

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let mut app = App::new();

    let (net_tx, _): (UnboundedSender<UiToNet>, UnboundedReceiver<UiToNet>) = unbounded_channel();
    let (ui_tx, mut ui_rx): (UnboundedSender<NetToUi>, UnboundedReceiver<NetToUi>) = unbounded_channel();

    app.net_tx = Some(net_tx.clone());

    loop {
        terminal.draw(|f| {
            match &app.screen {
                Screen::Login => draw_login(f, &app),
                Screen::Chat => draw_chat(f, &mut app),
                Screen::Error(err) => draw_error(f, &err, &app),
            }
        })?;

        while let Ok(evt) = ui_rx.try_recv() {
            match evt {
                NetToUi::Message(s) => {
                    app.push_message(s);
                }
                NetToUi::UserList(list) => {
                    app.set_users(list);
                }
                NetToUi::Error(e) => {
                    app.set_error(e);
                }
                NetToUi::ServerInfo(s) => {
                    app.push_message(format!("[SERVER] {}", s));
                }
            }
        }

        if event::poll(std::time::Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                match app.screen {
                    Screen::Login => {
                        if key.code == KeyCode::Enter && app.focus == Focus::LoginButton {
                            if app.username.is_empty() || app.password.is_empty() {
                                app.set_error("Username or password cannot be empty".to_string());
                            } else {
                                if !app.network_started {
                                    let ui_tx_clone = ui_tx.clone();
                                    let net_rx_clone = {
                                        let (new_ui, new_net_rx) = unbounded_channel::<UiToNet>();
                                        app.net_tx = Some(new_ui);
                                        new_net_rx
                                    };

                                    let addr = app.server_ip.clone();
                                    let username = app.username.clone();
                                    let password = app.password.clone();
                                    app.network_started = true;
                                    app.screen = Screen::Chat;
                                    app.focus = Focus::ChatInput;

                                    tokio::spawn(async move {
                                        start_network(addr, username, password, ui_tx_clone, net_rx_clone).await;
                                    });
                                } else {
                                    app.screen = Screen::Chat;
                                    app.focus = Focus::ChatInput;
                                }
                            }
                        } else {
                            handle_login_input_sync(&mut app, key.code)?;
                        }
                    }
                    Screen::Chat => {
                        if key.code == KeyCode::Enter {
                            let line = app.chat_input.trim().to_string();
                            if line.is_empty() || line.eq("/p ") {
                                app.chat_input.clear();
                            } else {
                                if let Some(tx) = &app.net_tx {
                                    let _ = tx.send(UiToNet::SendLine(line.clone()));
                                }
                                app.push_message(format!("{}: {}", app.username, line));
                                app.chat_input.clear();
                            }
                        } else {
                            handle_chat_input_sync(&mut app, key.code)?;
                        }
                    }
                    Screen::Error(_) => {
                        handle_error_input_sync(&mut app, key.code)?;
                    }
                }
            }
        }

        if app.exit {
            break;
        }

        if app.screen == Screen::Chat && app.chat_input.trim() == "/quit" {
            if let Some(tx) = &app.net_tx {
                let _ = tx.send(UiToNet::Quit);
            }
            break;
        }
    }

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    Ok(())
}

fn draw_error(f: &mut ratatui::Frame, error: &String, app: &App) {
    let area = f.area();

    let background = Block::default().style(Style::default().bg(Color::DarkGray));
    f.render_widget(background, area);

    let popup_area = centered_rect(50, 30, area);
    let block = Block::default()
        .title(ratatui::text::Span::styled(
            "Error",
            Style::default()
                .fg(Color::Red)
                .add_modifier(Modifier::BOLD),
        ))
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .style(Style::default().bg(Color::Black).fg(Color::White));
    f.render_widget(block, popup_area);

    let inner_chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage(70),
            Constraint::Percentage(30),
        ])
        .margin(2)
        .split(popup_area);

    let error_msg = Paragraph::new(error.clone())
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true })
        .style(Style::default().fg(Color::Red));
    f.render_widget(error_msg, inner_chunks[0]);

    let ok_button = Paragraph::new("[   OK   ]")
        .alignment(Alignment::Center)
        .style(if app.focus == Focus::ErrorOkButton {
            Style::default()
                .fg(Color::Black)
                .bg(Color::Red)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::Red)
        });
    f.render_widget(ok_button, inner_chunks[1]);
}

fn draw_login(f: &mut ratatui::Frame, app: &App) {
    let area = f.area();

    let background = Block::default().style(Style::default().bg(Color::Black));
    f.render_widget(background, area);

    let inner = centered_rect(60, 60, f.area());

    let border_block = Block::default()
        .title(ratatui::text::Span::styled(
            "",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ))
        .borders(Borders::ALL)
        .border_type(ratatui::widgets::BorderType::Rounded)
        .style(Style::default().bg(Color::Black).fg(Color::Cyan));
    f.render_widget(border_block, inner);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(8),
            Constraint::Length(2),
            Constraint::Length(2),
            Constraint::Length(2),
            Constraint::Length(2),
            Constraint::Length(1),
            Constraint::Length(2),
        ])
        .margin(2)
        .split(inner);

    let ferrum_banner = r#"
    ███████╗███████╗██████╗ ██████╗ ██╗   ██╗███╗   ███╗
    ██╔════╝██╔════╝██╔══██╗██╔══██╗██║   ██║████╗ ████║
    █████╗  █████╗  ██████╔╝██████╔╝██║   ██║██╔████╔██║
    ██╔══╝  ██╔══╝  ██╔══██╗██╔══██╗██║   ██║██║╚██╔╝██║
    ██║     ███████╗██║  ██║██║  ██║╚██████╔╝██║ ╚═╝ ██║
    ╚═╝     ╚══════╝╚═╝  ╚═╝╚═╝  ╚═╝ ╚═════╝ ╚═╝     ╚═╝
    "#;

    let ferrum_title = Paragraph::new(ferrum_banner)
        .alignment(Alignment::Center)
        .style(
            Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD)
            .bg(Color::Black),
        )
        .wrap(Wrap { trim: false });
    f.render_widget(ferrum_title, chunks[0]);

    let server_ip = Paragraph::new(format!("Server IP: {}", app.server_ip))
        .style(if app.focus == Focus::ServerIp {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default().fg(Color::Gray)
        });
    f.render_widget(server_ip, chunks[2]);

    let username = Paragraph::new(format!("Username: {}", app.username))
        .style(if app.focus == Focus::Username {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default().fg(Color::Gray)
        });
    f.render_widget(username, chunks[3]);

    let password_mask: String = app.password.chars().map(|_| '*').collect();
    let password = Paragraph::new(format!("Password: {}", password_mask))
        .style(if app.focus == Focus::Password {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default().fg(Color::Gray)
        });
    f.render_widget(password, chunks[4]);

    let login = Paragraph::new("[  Login  ]")
        .alignment(Alignment::Center)
        .style(if app.focus == Focus::LoginButton {
            Style::default().fg(Color::Black).bg(Color::Cyan)
        } else {
            Style::default().fg(Color::Cyan)
        });
    f.render_widget(login, chunks[6]);
}

fn draw_chat(f: &mut ratatui::Frame, app: &mut App) {
    let size = f.area();

    let background = Block::default().style(Style::default().bg(Color::Black));
    f.render_widget(background, size);

    let main_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(15), Constraint::Percentage(85)])
        .split(Rect {
            x: size.x,
            y: size.y,
            width: size.width,
            height: size.height - 3,
        });

    let input_area = Rect {
        x: size.x,
        y: size.height - 3,
        width: size.width,
        height: 3,
    };

    let users_text: String = if app.users.is_empty() {
        "No users".to_string()
    } else {
        app.users.join("\n")
    };

    let users = Paragraph::new(users_text)
        .block(Block::default().borders(Borders::ALL).title("Users").style(Style::default().bg(Color::Black)));
    f.render_widget(users, main_chunks[0]);

    let messages: Vec<ListItem> = app
        .messages
        .iter()
        .map(|m| ListItem::new(m.as_str()))
        .collect();

    let message_list = List::new(messages)
        .block(Block::default().borders(Borders::ALL).title("Messages"))
        .style(Style::default().fg(Color::White))
        .highlight_style(Style::default().bg(Color::Indexed(236)).add_modifier(Modifier::BOLD));

    f.render_stateful_widget(message_list, main_chunks[1], &mut app.scroll_state);

    let input = Paragraph::new(format!(
        "{}: {}",
        app.username, app.chat_input
    ))
    .block(Block::default().borders(Borders::ALL).style(Style::default().bg(Color::Black)))
    .style(Style::default().fg(Color::Cyan).bg(Color::Black));
    f.render_widget(input, input_area);
}

fn handle_login_input_sync(app: &mut App, code: KeyCode) -> Result<(), Box<dyn Error>> {
    match code {
        KeyCode::Tab => {
            app.focus = match app.focus {
                Focus::ServerIp => Focus::Username,
                Focus::Username => Focus::Password,
                Focus::Password => Focus::LoginButton,
                Focus::LoginButton => Focus::ServerIp,
                _ => Focus::ServerIp,
            }
        }
        KeyCode::Enter => {
            if app.focus == Focus::LoginButton {
            }
        }
        KeyCode::Char(c) => match app.focus {
            Focus::ServerIp => app.server_ip.push(c),
            Focus::Username => app.username.push(c),
            Focus::Password => app.password.push(c),
            _ => {}
        },
        KeyCode::Backspace => match app.focus {
            Focus::ServerIp => {
                app.server_ip.pop();
            }
            Focus::Username => {
                app.username.pop();
            }
            Focus::Password => {
                app.password.pop();
            }
            _ => {}
        },
        KeyCode::Esc => app.exit = true,
        _ => {}
    }
    Ok(())
}

fn handle_error_input_sync(app: &mut App, code: KeyCode) -> Result<(), Box<dyn Error>> {
    match code {
        KeyCode::Enter | KeyCode::Esc => {
            app.screen = match &app.previous_screen {
                Some(screen) => screen.clone(),
                None => Screen::Login,
            };
            app.focus = Focus::Username;
        }
        _ => {}
    }
    Ok(())
}

fn handle_chat_input_sync(app: &mut App, code: KeyCode) -> Result<(), Box<dyn Error>> {
    match code {
        KeyCode::Up => app.scroll_up(),
        KeyCode::Down  => app.scroll_down(),
        KeyCode::PageDown => for _ in 0..10 { app.scroll_down(); },
        KeyCode::PageUp => for _ in 0..10 { app.scroll_up(); },
        KeyCode::Char(c) => app.chat_input.push(c),
        KeyCode::Backspace => {
            app.chat_input.pop();
        }
        KeyCode::Esc => app.exit = true,
        _ => {}
    }
    Ok(())
}

fn centered_rect(percent_x: u16, percent_y: u16, r: Rect) -> Rect {
    let popup_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(r);

    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(popup_layout[1])[1]
}


async fn start_network(addr: String, username: String, password: String, ui_tx: UnboundedSender<NetToUi>, mut rx: UnboundedReceiver<UiToNet>) {
    let key_bytes = utils::hash(password.clone());
    let _ = KEY.set(key_bytes);

    let addr_use = if addr.is_empty() { DEFAULT_ADDR.to_string() } else { addr.clone() };
    let stream = match TcpStream::connect(addr_use.clone()).await {
        Ok(s) => s,
        Err(e) => {
            let _ = ui_tx.send(NetToUi::Error(format!("Failed to connect: {}", e)));
            return;
        }
    };

    let nonce = utils::get_nonce();
    let x = utils::encode_data(&nonce);

    let enc_username = match utils::encrypt(KEY.get().unwrap(), &username, &nonce) {
        Ok(enc) => format!("{}{}", x, enc),
        Err(e) => {
            let _ = ui_tx.send(NetToUi::Error(format!("Encryption error: {}", e)));
            return;
        }
    };

    let (reader, writer) = stream.into_split();
    let writer = Arc::new(Mutex::new(writer));

    let ui_tx_clone = ui_tx.clone();
    let writer_clone_for_reader = writer.clone();
    let enc_user_clone = enc_username.clone();
    tokio::spawn(async move {
        handle_server(reader, writer_clone_for_reader, enc_user_clone, ui_tx_clone).await;
    });

    let mut packet = Packet::new(&enc_username, "SERVER");
    packet.set_kind(PacketKind::LOGIN);
    let syn_packet = packet.serialize();
    if let Err(err) = writer.lock().await.write_all(&syn_packet).await {
        let _ = ui_tx.send(NetToUi::Error(format!("Write error: {}", err)));
        return;
    }

    let _ = ui_tx.send(NetToUi::ServerInfo(format!("Connected to {}", addr_use)));

    while let Some(data) = rx.recv().await {
        match data {
            UiToNet::SendLine(mut data) => {
                let (kind, recv);

                if data.starts_with("/p") {
                    kind = PacketKind::PRIVATE;
                    let data_spl: Vec<_> = data.splitn(3, ' ').collect();
                    if data_spl.len() < 3 {
                        let _ = ui_tx.send(NetToUi::Error(format!("Usage: /p <reciever> <message>")));
                        continue;
                    }

                    {
                        let map = LIST.get().unwrap();
                        recv = match map.lock().await.get(data_spl[1]).cloned() {
                            Some(x) => x,
                            None => {
                                let _ = ui_tx.send(NetToUi::Error(format!("Error: User doesnt exists")));
                                continue;
                            }
                        };
                    }
                    data = data_spl[2].to_string();
                } else {
                    kind = PacketKind::MESSAGE;
                    recv = String::from("SERVER");
                }

                let mut packet = Packet::new(&enc_username, &recv);
                packet.set_kind(kind);
                packet.set_data(KEY.get().unwrap(), &data);

                if let Err(err) = writer.lock().await.write_all(&packet.serialize()).await {
                    let _ = ui_tx.send(NetToUi::Error(format!("Error: {err}")));
                    break;
                }
            },
            UiToNet::Quit => {
                return;
            }
        }
    }
}

async fn handle_server(mut reader: OwnedReadHalf, writer: Arc<Mutex<OwnedWriteHalf>>, username: String, ui_tx: UnboundedSender<NetToUi>) {
    let mut buffer = [0u8; 4096];
    loop {
        let size = match reader.read(&mut buffer).await {
            Ok(0) => {
                let _ = ui_tx.send(NetToUi::Error("Server closed connection".to_string()));
                return;
            }
            Ok(n) => n,
            Err(err) => {
                let _ = ui_tx.send(NetToUi::Error(format!("Read error: {}", err)));
                return;
            }
        };

        let packet = match Packet::deserialize(&buffer[..size]) {
            Ok(pkt) => pkt,
            Err(e) => {
                let _ = ui_tx.send(NetToUi::Error(format!("Packet deserialize error: {}", e)));
                continue;
            }
        };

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
                        let _ = ui_tx.send(NetToUi::Error(format!("Decrypt error: {}", err)));
                        return;
                    }
                };
                let sender_name = get_username(packet.sender().to_string()).await
                    .unwrap_or_else(|| dec_username(packet.sender().to_string()).unwrap_or("guest".to_string()));
                let line = format!("[{:02}:{:02}] {}: {}", hour, minute, sender_name, data);
                let _ = ui_tx.send(NetToUi::Message(line));
            }
            PacketKind::PRIVATE => {
                let data = match packet.decrypt_pkt(KEY.get().unwrap()) {
                    Ok(x) => x,
                    Err(err) => {
                        let _ = ui_tx.send(NetToUi::Error(format!("Decrypt error: {}", err)));
                        return;
                    }
                };
                let sender_name = get_username(packet.sender().to_string()).await
                    .unwrap_or_else(|| dec_username(packet.sender().to_string()).unwrap_or("guest".to_string()));
                let line = format!("[{:02}:{:02}] {}(private): {}", hour, minute, sender_name, data);
                let _ = ui_tx.send(NetToUi::Message(line));
            }
            PacketKind::SERVER => {
                let line = format!("[{:02}:{:02}] {}: {}", hour, minute, packet.sender(), packet.data());
                let _ = ui_tx.send(NetToUi::Message(line));
            }
            PacketKind::JOIN => {
                let name = get_username(packet.sender().to_string()).await
                    .unwrap_or_else(|| dec_username(packet.data()).unwrap_or("guest".to_string()));
                let line = format!("[{:02}:{:02}] [SERVER] {} joined the chat!", hour, minute, name);
                let _ = ui_tx.send(NetToUi::Message(line));

                let mut ack = Packet::new(&username, "SERVER");
                ack.set_kind(PacketKind::USERLIST);
                if let Err(err) = writer.lock().await.write_all(&ack.serialize()).await {
                    let _ = ui_tx.send(NetToUi::Error(format!("Write error when requesting userlist: {}", err)));
                    return;
                }
            }
            PacketKind::LEFT => {
                let name = get_username(packet.sender().to_string()).await
                    .unwrap_or_else(|| dec_username(packet.data()).unwrap_or("guest".to_string()));
                let line = format!("[{:02}:{:02}] [SERVER] {} left the chat!", hour, minute, name);
                let _ = ui_tx.send(NetToUi::Message(line));

                let mut ack = Packet::new(&username, "SERVER");
                ack.set_kind(PacketKind::USERLIST);
                if let Err(err) = writer.lock().await.write_all(&ack.serialize()).await {
                    let _ = ui_tx.send(NetToUi::Error(format!("Write error when requesting userlist: {}", err)));
                    return;
                }
            }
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
                    let _ = ui_tx.send(NetToUi::Error(format!("Write error for AUTH ack: {}", err)));
                    return;
                }
            }
            PacketKind::USERLIST => {
                let list_vec = parse_userlist_and_update_global(packet.data()).await;
                let _ = ui_tx.send(NetToUi::UserList(list_vec));
            }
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

async fn get_username(encrypted_username: String) -> Option<String> {
    let map_arc = get_list_singleton();
    let map = map_arc.lock().await;

    for (username, enc_username) in map.iter() {
        if enc_username.eq(&encrypted_username) {
            return Some(username.clone());
        }
    }

    None
}

async fn parse_userlist_and_update_global(data: String) -> Vec<String> {
    let mut map_vec = Vec::new();
    let map_arc = get_list_singleton();
    let mut map = map_arc.lock().await;
    map.clear();

    for x in data.split('\t') {
        if x.is_empty() {
            continue;
        }
        if x.len() < 24 {
            eprintln!("[!] Error: Length of username is {}", x.len());
            continue;
        }
        let (nonce, enc_username) = x.split_at(24);
        let nonce = utils::decode_data(nonce).unwrap();
        let username = match utils::decrypt(KEY.get().unwrap(), enc_username, &nonce) {
            Ok(u) => u,
            Err(_) => continue,
        };
        map.insert(username.clone(), x.to_string());
        map_vec.push(username);
    }

    map_vec
}
