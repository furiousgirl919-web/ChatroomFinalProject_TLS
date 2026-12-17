use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split,};
use tokio_rustls::{TlsAcceptor,server::TlsStream,};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject,};

pub const PORT: u16 = 3500;

type Clients = Arc<Mutex<HashMap<usize, (String, UnboundedSender<String>)>>>;

const JOINED_STATUS: u16 = 100;
const IN_USE_STATUS: u16 = 101;
const TOO_LONG_STATUS: u16 = 102;
const INVALID_CHARACTER_STATUS: u16 = 103;
const MISSING_OR_EMPTY_STATUS: u16 = 104;

const EXITED_STATUS: u16 = 200;

const PUBLIC_MESSAGE_ACCEPTED: u16 = 300;
const PUBLIC_MESSAGE_TOO_LONG: u16 = 301;

const PRIVATE_MESSAGE_ACCEPTED: u16 = 400;
const USERNAME_NOT_FOUND: u16 = 401;
const PRIVATE_MESSAGE_TOO_LONG: u16 = 402;
const INVALID_RECIPIENT_USERNAME: u16 = 403;

const ERROR_STATUS: u16 = 500;

#[tokio::main]
async fn main() {
    let tls_config = match load_tls_config() {
        Ok(config) => config, Err(e) => {
            eprintln!("Failed to load TLS configuration: {e}");
            return;
        }
    };

    let acceptor = TlsAcceptor::from(tls_config);

    let listener = match TcpListener::bind(("0.0.0.0", PORT)).await {
        Ok(listener) => listener, Err(e) => {
            eprintln!("Failed to bind: {e}");
            return;
        }
    };

    println!("TLS chatroom listening on port {PORT}");

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    let client_counter = AtomicUsize::new(0);

    loop {
        let (stream, address) = match listener.accept().await {
            Ok(result) => result, Err(e) => {
                eprintln!("Connection error: {e}");
                continue;
            }
        };

        println!("Incoming connection from {address}");

        let client_id = client_counter.fetch_add(1, Ordering::SeqCst);

        let clients_clone = Arc::clone(&clients);

        let acceptor_clone = acceptor.clone();

        tokio::spawn(async move {
            let tls_stream = match acceptor_clone.accept(stream).await{ 
                Ok(stream) => stream, Err(e) => {
                    eprintln!("TLS handshake failed: {e}");
                    return;
                }
            };
            handle_client(client_id, tls_stream, clients_clone).await;
        });
    }
} // end of main

fn is_valid_username(username: &str) -> bool {
                        !username.is_empty() &&
                        username.chars().all(|c| { c.is_ascii_alphanumeric()})
} // end of is_valid_username


async fn handle_client (
    client_id: usize,
    stream: TlsStream<TcpStream>,
    clients: Clients
) {
    // create the buffer reader
    let (read_half, mut write_half) = split(stream);
    let mut reader = BufReader::new(read_half);
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let mut joined = false;
    let mut message = String::new();

    let writer_task = tokio::spawn(async move {
        while let Some(message) = rx.recv().await {
            if let Err(e) = write_half.write_all(format!("{message}\n").as_bytes()).await {
                eprintln!("{ERROR_STATUS} Failed to send message: {e}");
                break;
            }
        }

        if let Err(e) = write_half.shutdown().await {
            eprintln!("TLS shutdown error: {e}");
        }
    });
    // continously recive client messages
    loop {
            message.clear();

            match reader.read_line(&mut message).await{
                Ok(bytes) if bytes > 0 => {
                    let message = message.trim_end_matches(
                        &['\r','\n'][..]
                    );

                    if !joined{
                        if let Some(username) = message.strip_prefix("JOIN") {

                            let username = username.trim();
                            if username.is_empty()
                            {
                                if tx.send(MISSING_OR_EMPTY_STATUS.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                                continue;
                            }

                            if username.len() > 16{
                                if tx.send(TOO_LONG_STATUS.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                                continue;
                            }

                            if !is_valid_username(username) && !username.is_empty(){
                                if tx.send(INVALID_CHARACTER_STATUS.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                                continue;
                            }

                            let mut clients_lock = clients.lock().unwrap();

                            if clients_lock.values().any(|(name, _) | name == username)
                            {
                                if tx.send(IN_USE_STATUS.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                                continue;
                            }

                            clients_lock.insert(client_id, (username.to_string(), tx.clone()));
                            joined = true;

                            if tx.send(JOINED_STATUS.to_string()).is_err(){
                                eprintln!("{ERROR_STATUS} Failed to send message");
                                break;            
                            }

                            let notification = format!("JOINED {username}");
                            println!("\nCurrent members connected: ");

                            for(_, (name, _)) in clients_lock.iter() {
                                println!("- {name}");
                            }
                            drop(clients_lock);
                            broadcast_message(&notification, &clients);
                            println!("\n{notification}");
                            
                        } // end of if !joined

                        else {
                            if tx.send(MISSING_OR_EMPTY_STATUS.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                        }
                        continue;
                    }

                    else if message == "EXIT" {
                        println!("\nClient {client_id} requested to leave.");
                        if tx.send(EXITED_STATUS.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                        break;
                    }

                    else if let Some(text) = message.strip_prefix("PUBLIC ") {
                        //println!("RAW MESSAGE: {:?}", message);
                        if text.chars().count() > 1000{
                            if tx.send(PUBLIC_MESSAGE_TOO_LONG.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                                continue;
                        }
    
                        if tx.send(PUBLIC_MESSAGE_ACCEPTED.to_string()).is_err(){
                                eprintln!("{ERROR_STATUS} Failed to send message");
                                break;
                        }

                        let sender_name = {
                            let clients_lock = clients.lock().unwrap();

                            clients_lock.get(&client_id).map(|(username, _)| username.clone())
                        };

                        if let Some(username) = sender_name {
                            let notification = format!("PUBLIC {username}: {text}");

                            broadcast_message(&notification, &clients);

                            println!("{notification}");
                        }
                            
                        
                    }

                    else if let Some(remaining) = message.strip_prefix("PRIVATE "){
                        if remaining.chars().count() > 1000{
                            if tx.send(PRIVATE_MESSAGE_TOO_LONG.to_string()).is_err(){
                                    eprintln!("{ERROR_STATUS} Failed to send message");
                                    break;
                                }
                                continue;
                        }

                        let mut parts = remaining.splitn(2, ' ');

                        let recipient = parts.next().unwrap_or("");

                        let text = parts.next().unwrap_or("");

                        let sender_name = {
                            let clients_lock = clients.lock().unwrap();
                            clients_lock.get(&client_id).map(|(username, _)| username.clone())
                        }; 


                        if let Some(sender_name) = sender_name {
                            let status = private_message(
                                &sender_name,
                                recipient,
                                text,
                                &clients,
                            );

                            if tx.send(status.to_string()).is_err() {
                                break;
                            }

                            if status == PRIVATE_MESSAGE_ACCEPTED {
                                println!("[PRIVATE] {sender_name} -> {recipient}:{text}");
                            }

                        }
                        
                    }

                    else {
                        println!("Invalid protocal from {client_id}")
                    }
                }

                Ok(_) => {
                    println!("Client {client_id} disconnected.");
                    break;
                }

                Err(e) => {
                    eprintln!("{ERROR_STATUS} Reading error: {e}");
                    break;
                }
            }
        }//end of the loop

        let notification = {

            let mut clients_lock = clients.lock().unwrap();

            if let Some((username, _)) = clients_lock.remove(&client_id) {

                println!("\nLEFT {username}");

                println!("\nUpdated membership:");

            for (_, (name, _)) in clients_lock.iter() {
                println!("- {name}");
            }

            Some(format!("LEFT {username}"))

        } else {
            None
        }
    };

    // The mutex has now been released.

    if let Some(notification) = notification {
        broadcast_message(&notification, &clients);
    }

    // Close the outgoing channel after queued messages.
    drop(tx);

    // Wait for the writer task to finish.
    if let Err(e) = writer_task.await {
        eprintln!("Writer task failed: {e}");
    }
} //end of handle client

fn broadcast_message(message: &str, clients: &Clients) {
    let clients_lock = clients.lock().unwrap();

    for(client_id, (username, sender)) in clients_lock.iter() {
        if sender.send(message.to_string()).is_err() {
            eprintln!("{ERROR_STATUS} Failed to queue message to {username}(ID {client_id})");
        }
    }
}// end of brodcast funciton

fn private_message(
    sender: &str,
    recipient: &str,
    text: &str,
    clients: &Clients
) -> u16{
    if recipient.is_empty() || recipient.len() > 16 || !is_valid_username(recipient){
        return INVALID_RECIPIENT_USERNAME;
    }

    let clients_lock = clients.lock().unwrap();

    for(_, (username, sender_channel)) in clients_lock.iter() {
        if username == recipient {
            let message = format!(
                "PRIVATE {sender}: {text}"
            );

            return match sender_channel.send(message) {
                Ok(_) => PRIVATE_MESSAGE_ACCEPTED,
                Err(e) => {
                    eprintln!("{ERROR_STATUS} Failed to queue private message: {e}");
                    ERROR_STATUS
                }

            };
        }
    }
        return USERNAME_NOT_FOUND
}//end of private_message function

fn load_tls_config() -> Result<Arc<ServerConfig>, Box<dyn std::error::Error>> {

    let certs = CertificateDer::pem_file_iter("server-cert.pem")?
        .collect::<Result<Vec<_>, _>>()?;

    let private_key =
        PrivateKeyDer::from_pem_file("server-key.pem")?;

    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, private_key)?;

    Ok(Arc::new(config))
}//end of load_tls_config