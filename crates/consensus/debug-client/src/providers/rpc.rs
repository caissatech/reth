use crate::BlockProvider;
use alloy_provider::{ConnectionConfig, Network, Provider, ProviderBuilder, WebSocketConfig};
use futures::StreamExt;
use reth_node_api::Block;
use reth_tracing::tracing::{debug, warn};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Sender;

/// Block provider that fetches new blocks from an RPC endpoint using a connection that supports
/// RPC subscriptions.
#[derive(derive_more::Debug, Clone)]
pub struct RpcBlockProvider<N: Network, PrimitiveBlock> {
    #[debug(skip)]
    provider: Arc<dyn Provider<N>>,
    url: String,
    #[debug(skip)]
    convert: Arc<dyn Fn(N::BlockResponse) -> PrimitiveBlock + Send + Sync>,
}

impl<N: Network, PrimitiveBlock> RpcBlockProvider<N, PrimitiveBlock> {
    /// Create a new RPC block provider with the given RPC URL.
    pub async fn new(
        rpc_url: &str,
        convert: impl Fn(N::BlockResponse) -> PrimitiveBlock + Send + Sync + 'static,
    ) -> eyre::Result<Self> {
        Ok(Self {
            provider: Arc::new(
                ProviderBuilder::default()
                    .connect_with_config(
                        rpc_url,
                        ConnectionConfig::default().with_max_retries(u32::MAX).with_ws_config(
                            WebSocketConfig::default()
                                // allow larger messages/frames for big blocks
                                .max_frame_size(Some(128 * 1024 * 1024))
                                .max_message_size(Some(128 * 1024 * 1024)),
                        ),
                    )
                    .await?,
            ),
            url: rpc_url.to_string(),
            convert: Arc::new(convert),
        })
    }

    async fn poll_blocks(&self, tx: Sender<PrimitiveBlock>) {
        // NOTE: Some public HTTP RPCs are behind load balancers that do not keep `eth_new*Filter`
        // state pinned to a backend. The default `watch_*` helpers rely on filters and will often
        // fail with `-32000 filter not found`.
        //
        // Instead, we do simple `eth_blockNumber` polling + `eth_getBlockByNumber`.
        let mut last_sent: Option<u64> = None;

        loop {
            let head = match self.provider.get_block_number().await {
                Ok(head) => head,
                Err(err) => {
                    warn!(
                        target: "consensus::debug-client",
                        %err,
                        url=%self.url,
                        "Failed to poll block number",
                    );
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };

            let start = match last_sent {
                Some(last) if last < head => last.saturating_add(1),
                Some(_) => {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
                None => head,
            };

            for block_number in start..=head {
                match self.provider.get_block_by_number(block_number.into()).full().await {
                    Ok(Some(block)) => {
                        if tx.send((self.convert)(block)).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        warn!(
                            target: "consensus::debug-client",
                            url=%self.url,
                            block_number,
                            "Block not found by number",
                        );
                    }
                    Err(err) => {
                        warn!(
                            target: "consensus::debug-client",
                            %err,
                            url=%self.url,
                            block_number,
                            "Failed to fetch a block",
                        );
                    }
                }
            }

            last_sent = Some(head);
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

impl<N: Network, PrimitiveBlock> BlockProvider for RpcBlockProvider<N, PrimitiveBlock>
where
    PrimitiveBlock: Block + 'static,
{
    type Block = PrimitiveBlock;

    async fn subscribe_blocks(&self, tx: Sender<Self::Block>) {
        // First try websocket subscription (eth_subscribe).
        loop {
            match self.provider.subscribe_full_blocks().full().into_stream().await {
                Ok(mut stream) => {
                    while let Some(res) = stream.next().await {
                        match res {
                            Ok(block) => {
                                if tx.send((self.convert)(block)).await.is_err() {
                                    return;
                                }
                            }
                            Err(err) => {
                                warn!(
                                    target: "consensus::debug-client",
                                    %err,
                                    url=%self.url,
                                    "Failed to fetch a block",
                                );
                            }
                        }
                    }

                    // stream ended; retry
                    debug!(
                        target: "consensus::debug-client",
                        url=%self.url,
                        "Re-establishing block subscription",
                    );
                }
                Err(err) => {
                    // Not a websocket / provider doesn't support subscriptions → poll head.
                    debug!(
                        target: "consensus::debug-client",
                        %err,
                        url=%self.url,
                        "Failed to establish block subscription; falling back to eth_blockNumber polling",
                    );
                    self.poll_blocks(tx).await;
                    return;
                }
            }
        }
    }

    async fn get_block(&self, block_number: u64) -> eyre::Result<Self::Block> {
        let block = self
            .provider
            .get_block_by_number(block_number.into())
            .full()
            .await?
            .ok_or_else(|| eyre::eyre!("block not found by number {}", block_number))?;
        Ok((self.convert)(block))
    }
}
