use super::traits::StanzaHandler;
use crate::client::Client;
use crate::types::events::{Event, OfflineSyncCompleted, OfflineSyncPreview};
use async_trait::async_trait;
use log::{debug, info, warn};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use wa_rs_binary::node::{Node, NodeContent};

/// Ítems por petición de lote offline: el mismo tamaño que usa WhatsApp Web.
const OFFLINE_BATCH_SIZE: usize = 200;
/// Cadencia con la que se revisa el avance del drenaje.
const OFFLINE_PULL_TICK: Duration = Duration::from_millis(200);
/// Sin avance durante ~3 s se fuerza otra petición por si el servidor la retiene.
const OFFLINE_PULL_NUDGE_TICKS: u32 = 15;
/// Sin avance durante ~60 s se abandona el drenaje (el servidor no tiene más).
const OFFLINE_PULL_IDLE_TICKS: u32 = 300;

/// Handler for `<ib>` (information broadcast) stanzas.
///
/// Processes various server notifications including:
/// - Dirty state notifications
/// - Edge routing information
/// - Offline sync previews and completion notifications
/// - Thread metadata
#[derive(Default)]
pub struct IbHandler;

#[async_trait]
impl StanzaHandler for IbHandler {
    fn tag(&self) -> &'static str {
        "ib"
    }

    async fn handle(&self, client: Arc<Client>, node: Arc<Node>, _cancelled: &mut bool) -> bool {
        handle_ib_impl(client, &node).await;
        true
    }
}

async fn handle_ib_impl(client: Arc<Client>, node: &Node) {
    for child in node.children().unwrap_or_default() {
        match child.tag.as_str() {
            "dirty" => {
                let mut attrs = child.attrs();
                let dirty_type = match attrs.optional_string("type") {
                    Some(t) => t.to_string(),
                    None => {
                        warn!("Dirty notification missing 'type' attribute");
                        continue;
                    }
                };
                let timestamp = attrs.optional_string("timestamp").map(|s| s.to_string());

                debug!(
                    "Received dirty state notification for type: '{dirty_type}'. Sending clean IQ."
                );

                let client_clone = client.clone();

                tokio::spawn(async move {
                    if let Err(e) = client_clone
                        .clean_dirty_bits(&dirty_type, timestamp.as_deref())
                        .await
                    {
                        warn!("Failed to send clean dirty bits IQ: {e:?}");
                    }
                });
            }
            "edge_routing" => {
                // Edge routing info is used for optimized reconnection to WhatsApp servers.
                // When present, it should be sent as a pre-intro before the Noise handshake.
                // Format on wire: ED (2 bytes) + length (3 bytes BE) + routing_data + WA header
                if let Some(routing_info_node) = child.get_optional_child("routing_info") {
                    if let Some(NodeContent::Bytes(routing_bytes)) = &routing_info_node.content {
                        if !routing_bytes.is_empty() {
                            debug!(
                                "Received edge routing info ({} bytes), storing for reconnection",
                                routing_bytes.len()
                            );
                            let routing_bytes = routing_bytes.clone();
                            client
                                .persistence_manager
                                .modify_device(|device| {
                                    device.edge_routing_info = Some(routing_bytes);
                                })
                                .await;
                        } else {
                            debug!("Received empty edge routing info, ignoring");
                        }
                    } else {
                        debug!("Edge routing info node has no bytes content");
                    }
                } else {
                    debug!("Edge routing stanza has no routing_info child");
                }
            }
            "offline_preview" => {
                let mut attrs = child.attrs();
                let total = attrs.optional_u64("count").unwrap_or(0) as i32;
                let app_data_changes = attrs.optional_u64("appdata").unwrap_or(0) as i32;
                let messages = attrs.optional_u64("message").unwrap_or(0) as i32;
                let notifications = attrs.optional_u64("notification").unwrap_or(0) as i32;
                let receipts = attrs.optional_u64("receipt").unwrap_or(0) as i32;

                debug!(
                    target: "Client/OfflineSync",
                    "Offline preview: {} total ({} messages, {} notifications, {} receipts, {} app data changes)",
                    total, messages, notifications, receipts, app_data_changes,
                );

                client
                    .core
                    .event_bus
                    .dispatch(&Event::OfflineSyncPreview(OfflineSyncPreview {
                        total,
                        app_data_changes,
                        messages,
                        notifications,
                        receipts,
                    }));

                // WhatsApp Web no entrega el backlog completo: tras el primer lote
                // solo envía más cuando el cliente pide `<ib><offline_batch/>`.
                if total > 0 {
                    spawn_offline_pull(Arc::clone(&client), total.unsigned_abs() as usize);
                }
            }
            "offline" => {
                let mut attrs = child.attrs();
                let count = attrs.optional_u64("count").unwrap_or(0) as i32;

                debug!(target: "Client/OfflineSync", "Offline sync completed, received {} items", count);

                // Signal that offline sync is complete - post-login tasks are waiting for this.
                // This mimics WhatsApp Web's offlineDeliveryEnd event.
                client.offline_sync_completed.store(true, Ordering::Relaxed);
                client.offline_sync_notifier.notify_waiters();

                // NOTE: Session with primary phone (device 0) is established on login
                // BEFORE offline messages arrive (see client.rs post-login task).
                // This ensures PDO can send immediately when decryption fails.

                client
                    .core
                    .event_bus
                    .dispatch(&Event::OfflineSyncCompleted(OfflineSyncCompleted { count }));
            }
            "thread_metadata" => {
                // Present in some sessions; safe to ignore for now until feature implemented.
                debug!("Received thread metadata, ignoring for now.");
            }
            _ => {
                warn!("Unhandled ib child: <{}>", child.tag);
            }
        }
    }
}

/// Pide los lotes que faltan del backlog offline.
///
/// WhatsApp Web (`WAWebOfflineHandler.processOfflinePreviewIb`) anuncia el
/// backlog con `<ib><offline_preview count="N"/>`, entrega un primer lote de
/// ~5 stanzas y después espera peticiones `<ib><offline_batch count="200"/>`.
/// Sin esas peticiones la cola se descarta en silencio y los mensajes en vivo
/// quedan detenidos detrás de ella.
fn spawn_offline_pull(client: Arc<Client>, total: usize) {
    info!(
        target: "Client/OfflineSync",
        "Offline pull: iniciando drenaje de {total} ítems"
    );
    tokio::spawn(async move {
        let mut requested = 0usize;
        let mut last_seen = 0usize;
        let mut idle = 0u32;
        loop {
            if client.offline_sync_completed.load(Ordering::Acquire) {
                info!(
                    target: "Client/OfflineSync",
                    "Offline pull: drenaje completado tras {requested} ítems pedidos"
                );
                break;
            }
            let processed = client
                .offline_sync_metrics
                .processed_messages
                .load(Ordering::Acquire);
            if processed > last_seen {
                last_seen = processed;
                idle = 0;
            } else {
                idle = idle.saturating_add(1);
            }
            if idle >= OFFLINE_PULL_IDLE_TICKS {
                warn!(
                    target: "Client/OfflineSync",
                    "Offline pull: sin avance tras {processed}/{total} ítems ({} pedidos), abandonando; se reintentará en la próxima conexión",
                    requested
                );
                break;
            }
            let outstanding = requested.saturating_sub(processed);
            let should_request = (outstanding < OFFLINE_BATCH_SIZE
                || idle == OFFLINE_PULL_NUDGE_TICKS)
                && processed < total
                && requested < total.saturating_add(OFFLINE_BATCH_SIZE);
            if should_request {
                if client
                    .send_node(crate::build_offline_batch_request(OFFLINE_BATCH_SIZE))
                    .await
                    .is_err()
                {
                    warn!(
                        target: "Client/OfflineSync",
                        "Offline pull: fallo enviando petición de lote; abandonando"
                    );
                    break;
                }
                requested = requested.saturating_add(OFFLINE_BATCH_SIZE);
            }
            tokio::time::sleep(OFFLINE_PULL_TICK).await;
        }
    });
}
