use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::sync::mpsc::Sender;
use rustls::{ServerConfig, ServerConnection, StreamOwned};

use rustls::pki_types::{
    CertificateDer,
    PrivateKeyDer,
    pem::PemObject,
};

pub const PORT: u16 = 3500;

type Clients = Arc<Mutex<HashMap<usize, (String, Sender<String>)>>>;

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

fn main() {
//The default port.
    let tls_config = match load_tls_config() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Failed to configure TLS: {e}");
            return;
        }
    };

    let listener = match TcpListener::bind(("0.0.0.0", PORT)) {
        Ok(listener) => listener,
        Err(e) => {
            eprintln!("{ERROR_STATUS} Failed to bind: {e}");
            return;
        }
    };

    println!("Server is listening on port {PORT}");

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));
    let client_counter = Arc::new(AtomicUsize::new(0));

    for incoming in listener.incoming() {
        match incoming {
            Ok(client) => {
                let client_id = client_counter.fetch_add(1, Ordering::SeqCst);
                let clients_clone = Arc::clone(&clients);
                let config_clone = Arc::clone(&tls_config);

                thread::spawn(move || {
                    let connection = match ServerConnection::new(config_clone) {
                        Ok(connection) => connection,
                        Err(e) => {
                            eprintln!("TLS connection error: {e}");
                            return;
                        }
                    };

                    let tls_stream = StreamOwned::new(connection, client);
                    handle_client(client_id, tls_stream, clients_clone);
                });
            }
            Err(e) => eprintln!("{ERROR_STATUS} Connection error: {e}");
        }
    }
} // end of main

fn is_valid_username(username: &str) -> bool {
                        !username.is_empty() &&
                        username.chars().all(|c| { c.is_ascii_alphanumeric()})
} // end of is_valid_username

fn handle_client (
    client_id: usize,
    stream: StreamOwned<ServerConnection, TcpStream>,
    clients: Clients
) {
    // create the buffer reader
    let mut reader = BufReader::new(stream);
    let mut message = String::new();
    let mut joined = false;

    // continously recive client messages
    loop {
            message.clear();

            match reader.read_line(&mut message) {
                Ok(bytes) if bytes > 0 => {
                    let message = message.trim_end_matches(
                        &['\r','\n'][..]
                    );

                    if !joined{
                        if let Some(username) = message.strip_prefix("JOIN") {

                            let username = username.trim();
                            if username.is_empty()
                            {
                                if let Err(r) = writeln!(reader.get_ref(), "{MISSING_OR_EMPTY_STATUS}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                                continue;
                            }

                            if username.len() > 16{
                                if let Err(r) = writeln!(reader.get_ref(), "{TOO_LONG_STATUS}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                                continue;
                            }

                            if !is_valid_username(username) && !username.is_empty(){
                                if let Err(r) = writeln!(reader.get_ref(), "{INVALID_CHARACTER_STATUS}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                                continue;
                            }

                            let mut clients_lock = clients.lock().unwrap();

                            if clients_lock.values().any(|(name, _) | name == username)
                            {
                                if let Err(r) = writeln!(reader.get_ref(), "{IN_USE_STATUS}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                                continue;
                                
                            }

                            if let Err(r) = writeln!(reader.get_ref(), "{JOINED_STATUS}"){
                                eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                continue;            
                            }

                            let write_stream = match reader.get_ref().try_clone()
                            {
                                Ok(stream) => stream,

                                Err(e) => {
                                    eprintln!("{ERROR_STATUS} Failed to clone socket: {e}");
                                    break;
                                }
                            };

                            clients_lock.insert(client_id, (username.to_string(), write_stream));

                            joined = true;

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
                            if let Err(r) = writeln!(reader.get_ref(), "{MISSING_OR_EMPTY_STATUS}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                }
                            break;
                        }
                    }

                    else if message == "EXIT" {
                        println!("\nClient {client_id} requested to leave.");
                        if let Err(r) = writeln!(reader.get_ref(), "{EXITED_STATUS}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                }
                        break;
                    }

                    else if let Some(text) = message.strip_prefix("PUBLIC ") {
                        //println!("RAW MESSAGE: {:?}", message);
                        if message.strip_prefix("PUBLIC ").expect("REASON").chars().count() > 1000{
                            if let Err(r) = writeln!(reader.get_ref(), "{PUBLIC_MESSAGE_TOO_LONG}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                                continue;
                        }
                        else{
                            if let Err(r) = writeln!(reader.get_ref(), "{PUBLIC_MESSAGE_ACCEPTED}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                        }


                        let clients_lock = clients.lock().unwrap();

                        if let Some((username, _)) = clients_lock.get(&client_id) {
                            let notification = format!("PUBLIC {username}: {text}");
                            drop(clients_lock);
                            broadcast_message(&notification, &clients);
                            println!("\n{notification}");
                        }
                    }

                    else if let Some(remaining) = message.strip_prefix("PRIVATE "){
                        if message.strip_prefix("PRIVATE ").expect("REASON").chars().count() > 1000{
                            if let Err(r) = writeln!(reader.get_ref(), "{PRIVATE_MESSAGE_TOO_LONG}"){
                                    eprintln!("{ERROR_STATUS} Failed to send message: {r}");
                                    break;
                                }
                                continue;
                        }
                        
                        let clients_lock = clients.lock().unwrap();
                        let mut parts = remaining.splitn(2, ' ');

                        let recipient = match parts.next() {
                            Some(name) => name, 
                            None => continue
                        };

                        let text = match parts.next() {
                            Some(text) => text,
                            None => continue
                        };

                        if let Some((sender, _)) = clients_lock.get(&client_id) {
                            let sender_name = sender.clone();

                            drop(clients_lock);

                            private_message(
                                &sender_name,
                                reader.get_mut(),
                                recipient,
                                text,
                                &clients,
                            );

                            println!(
                                "[PRIVATE] {sender_name} {text}"
                            );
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
        }
        let mut clients_lock = clients.lock().unwrap();

        if let Some((username, _)) = clients_lock.remove(&client_id) {
            let notification = format!(
                "LEFT {username}"
            );
            println!("\n{notification}");
            
            println!("\nUpdated membership:");

            for(_, (name, _)) in clients_lock.iter() {
                println!("- {name}");
            }

            drop(clients_lock);
            broadcast_message(&notification, &clients);
        }
    } //end of handle client

fn broadcast_message(message: &str, clients: &Clients) {
    let clients_lock = clients.lock().unwrap();

    for(client_id, (username, stream)) in clients_lock.iter_mut() {
        if let Err(e) = sender.send(message.to_string()) {
            eprintln!("{ERROR_STATUS} Failed to send message to {username}(ID {client_id}): {e}");
        }
    }
}// end of brodcast funciton

fn private_message(
    sender: &str,
    sender_stream: &mut TcpStream,
    recipient: &str,
    text: &str,
    clients: &Clients
){
    let mut clients_lock = clients.lock().unwrap();
    let mut found = false;

    for(_, (username, stream)) in clients_lock.iter_mut() {
        if username == recipient {
            found = true;
            let message = format!(
                "PRIVATE {sender}: {text}"
            );

            if let Err(e) = writeln!(stream, "{message}") {
                eprintln!(
                    "{ERROR_STATUS} Failed to send private message to {recipient}: {e}"
                );
                return;
            }

            let _ = writeln!(
                sender_stream,
                "{PRIVATE_MESSAGE_ACCEPTED}"
            );

            return;
        }
    }

    if !found {
        if let Err(r) = writeln!(sender_stream, "{USERNAME_NOT_FOUND}"){
            eprintln!("{ERROR_STATUS} Failed to send message: {r}");
            }
            return;
        }

    if recipient.is_empty()
        {
            if let Err(r) = writeln!(sender_stream, "{INVALID_RECIPIENT_USERNAME}"){
                eprintln!("{ERROR_STATUS} Failed to send message: {r}");
            }
            return;
        }

    if recipient.len() > 16{
        if let Err(r) = writeln!(sender_stream, "{INVALID_RECIPIENT_USERNAME}"){
            eprintln!("{ERROR_STATUS} Failed to send message: {r}");
        }
        return;
    }

    if !is_valid_username(recipient){
        if let Err(r) = writeln!(sender_stream, "{INVALID_RECIPIENT_USERNAME}"){
            eprintln!("{ERROR_STATUS} Failed to send message: {r}");
        }
        return;
    }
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