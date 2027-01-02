use std::net::Ipv4Addr;

use tokio::net::TcpSocket;

/// Bind without listening so connections fail immediately and no other
/// server can take the port. Keep the socket alive while using the URL (#777).
pub(crate) fn endpoint() -> (TcpSocket, String) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let addr = socket.local_addr().unwrap();
    (socket, format!("http://{addr}"))
}
