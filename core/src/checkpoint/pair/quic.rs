//! Paired originals on reliable streams, using Agave's Quinn and TLS stack.
use {
    super::{
        Delivery, FRAME_HEADER, Originals, PAIR_BYTES, PAIR_WINDOW, QuicPeer, network, stream,
    },
    anyhow::{Context, Result, ensure},
    futures::{StreamExt, stream::FuturesUnordered},
    quinn::{
        ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig, TransportConfig,
        crypto::rustls::{QuicClientConfig, QuicServerConfig},
    },
    rustls::pki_types::CertificateDer,
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_tls_utils::{
        get_pubkey_from_tls_certificate, new_dummy_x509_certificate, tls_client_config_builder,
        tls_server_config_builder,
    },
    solana_turbine::block_stream::{SourceBudget, trace_egress},
    std::{collections::VecDeque, net::SocketAddr, sync::Arc, thread, time::Duration},
    tokio::{
        runtime::{Builder, Runtime},
        sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
        time::{sleep, timeout},
    },
};

const ALPN: &[u8] = b"agave-paired-originals/1";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const STREAM_TIMEOUT: Duration = Duration::from_secs(8);
const IO_CHUNK: usize = 64 * 1024;

fn transport(streams: u32) -> Arc<TransportConfig> {
    let mut config = TransportConfig::default();
    config
        .max_concurrent_bidi_streams(streams.into())
        .max_concurrent_uni_streams(0u32.into())
        .datagram_receive_buffer_size(None)
        .stream_receive_window((8u32 * 1024 * 1024).into())
        .receive_window((32u32 * 1024 * 1024).into())
        .keep_alive_interval(Some(Duration::from_secs(2)));
    Arc::new(config)
}

fn client_config(identity: &Keypair) -> Result<ClientConfig> {
    let (cert, key) = new_dummy_x509_certificate(identity);
    let mut tls = tls_client_config_builder().with_client_auth_cert(vec![cert], key)?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let mut config = ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
    config.transport_config(transport(0));
    Ok(config)
}

fn server_config(identity: &Keypair) -> Result<ServerConfig> {
    let (cert, key) = new_dummy_x509_certificate(identity);
    let mut tls = tls_server_config_builder().with_single_cert(vec![cert], key)?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let mut config = ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
    config.transport_config(transport(PAIR_WINDOW as u32));
    config.migration(false);
    config.max_incoming(PAIR_WINDOW);
    Ok(config)
}

fn verify_peer(connection: &Connection, expected: Pubkey) -> Result<()> {
    let certificates = connection
        .peer_identity()
        .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
        .context("missing paired peer certificate")?;
    let key = certificates
        .first()
        .and_then(get_pubkey_from_tls_certificate);
    ensure!(key == Some(expected), "unexpected paired peer identity");
    Ok(())
}

fn runtime() -> Result<Runtime> {
    Ok(Builder::new_current_thread().enable_all().build()?)
}

pub(in crate::checkpoint) struct Listener {
    // Dropping custody closes the endpoint and its streams.
    _stop: oneshot::Sender<()>,
}

pub(super) fn listen(
    address: SocketAddr,
    identity: &Keypair,
    source: Pubkey,
    originals: Arc<Originals>,
) -> Result<Listener> {
    let runtime = runtime()?;
    let endpoint = {
        let _runtime = runtime.enter();
        Endpoint::server(server_config(identity)?, address)?
    };
    let (stop, stopped) = oneshot::channel();
    thread::Builder::new()
        .name("paired-quic-rx".into())
        .spawn(move || {
            runtime.block_on(async {
                tokio::select! {
                    _ = stopped => (),
                    _ = receive(&endpoint, source, originals) => (),
                }
                endpoint.close(0u32.into(), b"paired receiver stopping");
            });
        })?;
    Ok(Listener { _stop: stop })
}

async fn receive(endpoint: &Endpoint, source: Pubkey, originals: Arc<Originals>) {
    let connections = Arc::new(Semaphore::new(PAIR_WINDOW));
    let streams = Arc::new(Semaphore::new(PAIR_WINDOW));
    let bytes = Arc::new(Semaphore::new(PAIR_BYTES));
    while let Some(incoming) = endpoint.accept().await {
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            incoming.refuse();
            continue;
        };
        let (streams, bytes, originals) = (streams.clone(), bytes.clone(), originals.clone());
        tokio::spawn(async move {
            let _permit = permit;
            let Ok(Ok(connection)) = timeout(CONNECT_TIMEOUT, incoming).await else {
                return;
            };
            if verify_peer(&connection, source).is_err() {
                connection.close(1u32.into(), b"unexpected paired peer");
                return;
            }
            while let Ok((send, recv)) = connection.accept_bi().await {
                let Ok(permit) = streams.clone().acquire_owned().await else {
                    break;
                };
                let (bytes, originals) = (bytes.clone(), originals.clone());
                tokio::spawn(async move {
                    if let Err(error) = retain(send, recv, bytes, permit, originals).await {
                        log::debug!("paired QUIC original: {error:#}");
                    }
                });
            }
        });
    }
}

async fn retain(
    mut send: SendStream,
    mut recv: RecvStream,
    bytes: Arc<Semaphore>,
    stream_permit: OwnedSemaphorePermit,
    originals: Arc<Originals>,
) -> Result<()> {
    let mut header = [0; FRAME_HEADER];
    timeout(STREAM_TIMEOUT, recv.read_exact(&mut header)).await??;
    let id = wincode::deserialize_exact(&header[..40])?;
    let size = u32::from_be_bytes(header[40..].try_into()?);
    ensure!(
        size as usize <= network::MAX_FRAME,
        "oversized paired original"
    );
    let permit = timeout(
        STREAM_TIMEOUT,
        bytes.acquire_many_owned(size + FRAME_HEADER as u32),
    )
    .await??;
    let mut raw = vec![0; size as usize];
    for chunk in raw.chunks_mut(IO_CHUNK) {
        timeout(STREAM_TIMEOUT, recv.read_exact(chunk)).await??;
    }
    timeout(STREAM_TIMEOUT, recv.read_to_end(0)).await??;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _stream = stream_permit;
        originals.retain(id, &raw)?;
        stream::trace("pair-quic", id);
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    send.write_all(&[1]).await?;
    send.finish()?;
    Ok(())
}

pub(super) fn start(
    identity: &Keypair,
    peer: QuicPeer,
    incoming: mpsc::Receiver<Delivery>,
    budget: Option<SourceBudget>,
) -> Result<()> {
    let runtime = runtime()?;
    let bind = if peer.address.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let mut endpoint = {
        let _runtime = runtime.enter();
        Endpoint::client(bind.parse()?)?
    };
    endpoint.set_default_client_config(client_config(identity)?);
    thread::Builder::new()
        .name("paired-quic-tx".into())
        .spawn(move || {
            runtime.block_on(deliver(endpoint, peer, incoming, budget));
        })?;
    Ok(())
}

async fn connect(endpoint: &Endpoint, peer: &QuicPeer) -> Result<Connection> {
    let connection = timeout(
        CONNECT_TIMEOUT,
        endpoint.connect(peer.address, "localhost")?,
    )
    .await??;
    if let Err(error) = verify_peer(&connection, peer.identity) {
        connection.close(1u32.into(), b"unexpected paired peer");
        return Err(error);
    }
    Ok(connection)
}

async fn deliver(
    endpoint: Endpoint,
    peer: QuicPeer,
    mut incoming: mpsc::Receiver<Delivery>,
    mut budget: Option<SourceBudget>,
) {
    let mut pending = VecDeque::new();
    loop {
        if pending.is_empty() {
            let Some(delivery) = incoming.recv().await else {
                break;
            };
            pending.push_back(delivery);
        }
        match connect(&endpoint, &peer).await {
            Ok(connection) => {
                send_window(&connection, &mut incoming, &mut pending, budget.as_mut()).await;
                connection.close(0u32.into(), b"paired streams finished");
            }
            Err(error) => log::debug!("connect paired QUIC peer {}: {error:#}", peer.address),
        }
        if !pending.is_empty() {
            sleep(Duration::from_millis(100)).await;
        }
    }
}

async fn send_window(
    connection: &Connection,
    incoming: &mut mpsc::Receiver<Delivery>,
    pending: &mut VecDeque<Delivery>,
    mut budget: Option<&mut SourceBudget>,
) {
    let mut active = FuturesUnordered::new();
    let mut input_open = true;
    let mut reconnect = false;
    loop {
        while !reconnect && active.len() < PAIR_WINDOW {
            let Some(delivery) = pending.pop_front() else {
                break;
            };
            let delay = budget.as_deref_mut().map_or(Ok(Duration::ZERO), |budget| {
                budget.reserve(delivery.raw.len() + FRAME_HEADER)
            });
            active.push(async move {
                let result = async {
                    sleep(delay?).await;
                    send(connection, &delivery).await
                }
                .await;
                (delivery, result)
            });
        }
        if active.is_empty() && (reconnect || !input_open) {
            return;
        }
        tokio::select! {
            Some((delivery, result)) = active.next() => match result {
                Ok(()) => {
                    trace_egress("lan-paired", delivery.raw.len() + FRAME_HEADER, active.len() + 1 + pending.len() + incoming.len());
                    stream::trace("pair-delivered", delivery.id);
                }
                Err(error) => {
                    log::debug!("retry paired QUIC original {:?}: {error:#}", delivery.id);
                    pending.push_back(delivery);
                    reconnect = true;
                }
            },
            delivery = incoming.recv(), if input_open && !reconnect && active.len() < PAIR_WINDOW => {
                if let Some(delivery) = delivery {
                    pending.push_back(delivery);
                } else {
                    input_open = false;
                }
            },
        }
    }
}

async fn send(connection: &Connection, delivery: &Delivery) -> Result<()> {
    let (mut send, mut recv) = timeout(STREAM_TIMEOUT, connection.open_bi()).await??;
    let mut header = [0; FRAME_HEADER];
    header[..40].copy_from_slice(&wincode::serialize(&delivery.id)?);
    header[40..].copy_from_slice(&(delivery.raw.len() as u32).to_be_bytes());
    timeout(STREAM_TIMEOUT, send.write_all(&header)).await??;
    for chunk in delivery.raw.chunks(IO_CHUNK) {
        timeout(STREAM_TIMEOUT, send.write_all(chunk)).await??;
    }
    send.finish()?;
    ensure!(
        timeout(STREAM_TIMEOUT, recv.read_to_end(1)).await?? == [1],
        "paired original was rejected"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*, agave_votor_messages::consensus_message::Block, solana_signer::Signer,
        std::sync::atomic::AtomicUsize,
    };

    fn delivery(slot: u64) -> Delivery {
        let raw = Arc::new(vec![slot as u8; 1024]);
        Delivery {
            id: Block::new_unique(slot),
            bytes: Arc::new(AtomicUsize::new(raw.len() + FRAME_HEADER)),
            raw,
        }
    }

    #[tokio::test]
    async fn later_stream_receipt_can_arrive_first() -> Result<()> {
        let lan = Keypair::new();
        let wan = Keypair::new();
        let server = Endpoint::server(server_config(&wan)?, "127.0.0.1:0".parse()?)?;
        let mut client = Endpoint::client("127.0.0.1:0".parse()?)?;
        client.set_default_client_config(client_config(&lan)?);
        let peer = QuicPeer {
            address: server.local_addr()?,
            identity: wan.pubkey(),
        };
        let (received, first_received) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let first = delivery(1);
        let second = delivery(2);
        let (first_id, second_id) = (first.id, second.id);
        let receiver = tokio::spawn(async move {
            let connection = server
                .accept()
                .await
                .context("missing QUIC connection")?
                .await?;
            verify_peer(&connection, lan.pubkey())?;
            assert!(verify_peer(&connection, Pubkey::new_unique()).is_err());

            let (mut receipt, mut stream) = connection.accept_bi().await?;
            let first_wire = stream.read_to_end(2048).await?;
            assert_eq!(
                wincode::deserialize_exact::<Block>(&first_wire[..40])?,
                first_id
            );
            received.send(()).unwrap();

            let (mut next_receipt, mut stream) = connection.accept_bi().await?;
            let second_wire = stream.read_to_end(2048).await?;
            assert_eq!(
                wincode::deserialize_exact::<Block>(&second_wire[..40])?,
                second_id
            );
            next_receipt.write_all(&[1]).await?;
            next_receipt.finish()?;
            released.await?;
            receipt.write_all(&[1]).await?;
            receipt.finish()?;
            receipt.stopped().await?;
            Ok::<_, anyhow::Error>(())
        });
        let connection = connect(&client, &peer).await?;
        let earlier = {
            let connection = connection.clone();
            tokio::spawn(async move { send(&connection, &first).await })
        };
        timeout(CONNECT_TIMEOUT, first_received).await??;
        timeout(CONNECT_TIMEOUT, send(&connection, &second)).await??;
        assert!(!earlier.is_finished());
        release.send(()).unwrap();
        timeout(CONNECT_TIMEOUT, earlier).await???;
        timeout(CONNECT_TIMEOUT, receiver).await???;
        Ok(())
    }
}
