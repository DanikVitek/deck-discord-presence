//! Windows/Proton helper binary bridging `\\.\pipe\discord-ipc-0` inside a
//! Wine/Proton prefix to the Steam Deck daemon's loopback TCP listener.
//!
//! Because `pressure-vessel` containers always share `127.0.0.1` with the host,
//! relaying over loopback avoids Unix-socket bind-mount failures across
//! Proton container boundaries.

#[cfg(windows)]
mod win_bridge {
    use core::net::{
        Ipv4Addr,
        SocketAddr,
    };
    use std::io;

    use tokio::io::copy_bidirectional;
    use tokio::net::TcpStream;
    use tokio::net::windows::named_pipe::ServerOptions;

    const PIPE_NAME: &str = r"\\.\pipe\discord-ipc-0";
    const DEFAULT_PORT: u16 = 48722;

    fn parse_port() -> u16 {
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--port"
                && let Some(val) = args.next()
                && let Ok(port) = val.parse::<u16>()
            {
                return port;
            }
        }
        std::env::var("DECK_DISCORD_BRIDGE_PORT")
            .ok()
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(DEFAULT_PORT)
    }

    pub async fn run() -> io::Result<()> {
        let port = parse_port();
        let target = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let mut server = ServerOptions::new()
            .first_pipe_instance(true)
            .create(PIPE_NAME)?;

        loop {
            server.connect().await?;
            let connected = server;
            server = ServerOptions::new().create(PIPE_NAME)?;

            tokio::spawn(async move {
                let Ok(mut tcp) = TcpStream::connect(target).await else {
                    return;
                };
                let _ = tcp.set_nodelay(true);
                let mut pipe = connected;
                let _ = copy_bidirectional(&mut pipe, &mut tcp).await;
            });
        }
    }
}

cfg_select! {
    windows => {
        fn main() -> std::io::Result<()> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            runtime.block_on(win_bridge::run())
        }
    }
    _ => {
        fn main() {
            eprintln!(
                "deck-discord-pipe-bridge targets Windows/Proton (build with --target x86_64-pc-windows-gnu)."
            );
        }
    }
}
