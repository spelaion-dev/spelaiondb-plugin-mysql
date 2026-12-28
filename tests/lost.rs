//! A connection lost while a statement runs: the error says the system's reason, once
//! (SpelaionDB's SDB-794). The server is a few packets written here, so this runs everywhere.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};

use futures_util::TryStreamExt;
use spelaion_driver_api::{ConnectParams, Driver, DriverError, ExecOptions, TlsMode};
use spelaion_driver_mysql::MysqlDriver;

/// The statement the server never answers.
const LOST: &str = "select 'the server goes away'";

fn send(client: &mut TcpStream, number: u8, body: &[u8]) {
    let length = u32::try_from(body.len()).unwrap().to_le_bytes();
    let packet = [&length[..3], &[number], body].concat();
    client.write_all(&packet).unwrap();
}

/// A server that lets anyone in and answers "OK" to everything, until it is sent [`LOST`]: it
/// closes there without reading the packet to its end, which resets the connection.
fn server_that_goes_away() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut hello = b"\x0a8.4.0\0".to_vec();
        hello.extend([1, 0, 0, 0]); // the connection's id
        hello.extend(b"12345678\0"); // the first part of the challenge
        hello.extend([0x01, 0x82, 45, 2, 0, 0x08, 0, 21]); // what it can do: no TLS
        hello.extend([0; 10]);
        hello.extend(b"123456789012\0mysql_native_password\0");
        send(&mut client, 0, &hello);

        let mut header = [0; 4];
        while client.read_exact(&mut header).is_ok() {
            let length = u32::from_le_bytes([header[0], header[1], header[2], 0]);
            let mut body = vec![0; length as usize - 1];
            client.read_exact(&mut body).unwrap();
            if body.get(1..) == Some(&LOST.as_bytes()[..LOST.len() - 1]) {
                return;
            }
            client.read_exact(&mut [0]).unwrap();
            send(&mut client, header[3] + 1, &[0, 0, 0, 2, 0, 0, 0]);
        }
    });
    address
}

#[tokio::test]
async fn a_lost_connection_says_the_systems_reason_once() {
    for driver in [MysqlDriver::mysql(), MysqlDriver::mariadb()] {
        let address = server_that_goes_away();
        let params = ConnectParams {
            host: address.ip().to_string(),
            port: address.port(),
            user: "someone".into(),
            tls: TlsMode::Disable,
            ..Default::default()
        };
        let conn = driver.connect(&params).await.unwrap();
        let options = ExecOptions::default();
        let ended = match conn.execute(LOST, &options).await {
            Ok(events) => events.try_collect::<Vec<_>>().await,
            Err(e) => Err(e),
        };
        let Err(DriverError::Connection(text)) = ended else {
            panic!("{ended:?}");
        };
        // The system's words, in its own language, end with its code.
        let reason = text.rsplit(": ").next().unwrap();
        assert!(reason.contains("(os error "), "{text}");
        assert_eq!(text, format!("Input/output error: {reason}"));
    }
}
