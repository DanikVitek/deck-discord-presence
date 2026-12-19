// `#[zbus::interface]` expands to a sibling `Interface` impl that uses
// `std::collections::HashMap` internally.
#![expect(
    clippy::disallowed_types,
    reason = "#[zbus::interface] expands to a sibling Interface impl referencing std::collections::HashMap"
)]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicU32,
    Ordering,
};

use anyhow::{
    Result,
    anyhow,
};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    warn,
};
use zbus::export::futures_core::Stream;
use zbus::fdo::{
    DBusProxy,
    Error as FdoError,
};
use zbus::object_server::SignalEmitter;
use zbus::proxy::CacheProperties;
use zbus::wire::{
    ObjectPath,
    OwnedVariant,
    Str,
    Structure,
    Type,
    Variant,
};
use zbus::{
    Connection,
    connection,
    interface,
    proxy,
};

use crate::state::{
    DaemonState,
    StatusSnapshot,
};
use crate::tray::icon::argb_icon;
use crate::tray::{
    TrayAction,
    format_detail_line,
    format_pin,
    format_status_line,
    icon_kind_for,
};

const SNI_OBJECT_PATH: &str = "/StatusNotifierItem";
const MENU_OBJECT_PATH: &str = "/MenuBar";
const MENU_PATH: ObjectPath<'static> = ObjectPath::from_static_str_unchecked(MENU_OBJECT_PATH);
const WATCHER_SERVICE: &str = "org.kde.StatusNotifierWatcher";

const ITEM_ROOT: i32 = 0;
const ITEM_STATUS: i32 = 1;
const ITEM_DETAIL: i32 = 2;
const ITEM_SEP_TOP: i32 = 3;
const ITEM_PAIRING: i32 = 4;
const ITEM_REFRESH_DB: i32 = 5;
const ITEM_AUTOSTART: i32 = 6;
const ITEM_SEP_BOTTOM: i32 = 7;
const ITEM_QUIT: i32 = 8;

const ALL_MENU_IDS: [i32; 8] = [
    ITEM_STATUS,
    ITEM_DETAIL,
    ITEM_SEP_TOP,
    ITEM_PAIRING,
    ITEM_REFRESH_DB,
    ITEM_AUTOSTART,
    ITEM_SEP_BOTTOM,
    ITEM_QUIT,
];

type Pixmap = (i32, i32, Vec<u8>);
type ToolTipTuple = (String, Vec<Pixmap>, String, String);
type PropsMap = BTreeMap<String, OwnedVariant>;

/// Wire-format node for `com.canonical.dbusmenu` `(ia{sv}av)`.
#[derive(Debug, Clone, Serialize, Type)]
struct MenuItemLayout {
    id: i32,
    properties: PropsMap,
    children: Vec<OwnedVariant>,
}

impl MenuItemLayout {
    fn into_variant(self) -> zbus::Result<OwnedVariant> {
        let structure = Structure::builder()
            .add_field(self.id)
            .add_field(self.properties)
            .add_field(self.children)
            .build()?;
        OwnedVariant::try_from(Variant::from(structure))
    }
}

#[proxy(
    interface = "org.kde.StatusNotifierWatcher",
    default_service = "org.kde.StatusNotifierWatcher",
    default_path = "/StatusNotifierWatcher"
)]
trait StatusNotifierWatcher {
    async fn register_status_notifier_item(&self, service: &str) -> zbus::Result<()>;
}

#[derive(Debug)]
struct SniItem {
    state: Arc<DaemonState>,
}

#[expect(
    clippy::unused_self,
    reason = "#[zbus::interface] requires &self receiver on D-Bus methods and properties"
)]
#[interface(name = "org.kde.StatusNotifierItem")]
impl SniItem {
    fn context_menu(&self, x: i32, y: i32) -> zbus::fdo::Result<()> {
        let _ = (x, y);
        Err(FdoError::UnknownMethod(
            "use DBusMenu interface at /MenuBar".to_owned(),
        ))
    }

    fn secondary_activate(&self, x: i32, y: i32) {
        let _ = (x, y);
    }

    fn scroll(&self, delta: i32, orientation: &str) {
        let _ = (delta, orientation);
    }

    fn provide_xdg_activation_token(&self, token: &str) {
        let _ = token;
    }

    #[zbus(property)]
    fn category(&self) -> &'static str {
        "ApplicationStatus"
    }

    #[zbus(property)]
    fn id(&self) -> &'static str {
        "deck-discord-pc"
    }

    #[zbus(property)]
    fn title(&self) -> &'static str {
        "Deck Discord Presence"
    }

    #[zbus(property)]
    fn status(&self) -> &'static str {
        "Active"
    }

    #[zbus(property)]
    fn window_id(&self) -> i32 {
        0
    }

    #[zbus(property)]
    fn icon_theme_path(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn menu(&self) -> ObjectPath<'static> {
        MENU_PATH.clone()
    }

    #[zbus(property)]
    fn item_is_menu(&self) -> bool {
        true
    }

    #[zbus(property)]
    fn icon_name(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn icon_pixmap(&self) -> Vec<Pixmap> {
        let snap = self.state.snapshot();
        vec![(32, 32, argb_icon(icon_kind_for(&snap)))]
    }

    #[zbus(property)]
    fn overlay_icon_name(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn overlay_icon_pixmap(&self) -> Vec<Pixmap> {
        Vec::new()
    }

    #[zbus(property)]
    fn attention_icon_name(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn attention_icon_pixmap(&self) -> Vec<Pixmap> {
        Vec::new()
    }

    #[zbus(property)]
    fn attention_movie_name(&self) -> &'static str {
        ""
    }

    #[zbus(property)]
    fn tool_tip(&self) -> ToolTipTuple {
        let snap = self.state.snapshot();
        (
            String::new(),
            Vec::new(),
            format_status_line(&snap),
            format_detail_line(&snap),
        )
    }

    #[zbus(signal)]
    async fn new_title(emitter: &SignalEmitter<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_icon(emitter: &SignalEmitter<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_tool_tip(emitter: &SignalEmitter<'_>) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn new_status(emitter: &SignalEmitter<'_>, status: &str) -> zbus::Result<()>;
}

#[derive(Debug)]
struct DbusMenu {
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<TrayAction>,
    revision: Arc<AtomicU32>,
}

#[expect(
    clippy::unused_self,
    clippy::needless_pass_by_value,
    reason = "#[zbus::interface] requires &self and owned D-Bus deserialized arguments"
)]
#[interface(name = "com.canonical.dbusmenu")]
impl DbusMenu {
    fn get_layout(
        &self,
        parent_id: i32,
        recursion_depth: i32,
        property_names: Vec<String>,
    ) -> zbus::fdo::Result<(u32, MenuItemLayout)> {
        let snap = self.state.snapshot();
        let revision = self.revision.load(Ordering::Relaxed);
        let include_children = recursion_depth != 0;
        let layout = build_layout(&snap, parent_id, include_children, &property_names)
            .ok_or_else(|| FdoError::InvalidArgs("parentId not found".to_owned()))?;
        Ok((revision, layout))
    }

    fn get_group_properties(
        &self,
        ids: Vec<i32>,
        property_names: Vec<String>,
    ) -> Vec<(i32, PropsMap)> {
        let snap = self.state.snapshot();
        let target_ids: &[i32] = if ids.is_empty() { &ALL_MENU_IDS } else { &ids };
        target_ids
            .iter()
            .filter_map(|&id| {
                build_menu_properties(&snap, id, &property_names).map(|props| (id, props))
            })
            .collect()
    }

    fn get_property(&self, id: i32, name: &str) -> zbus::fdo::Result<OwnedVariant> {
        let snap = self.state.snapshot();
        let filter = [name.to_owned()];
        build_menu_properties(&snap, id, &filter)
            .and_then(|mut map| map.remove(name))
            .ok_or_else(|| FdoError::InvalidArgs("property not found".to_owned()))
    }

    fn event(
        &self,
        id: i32,
        event_id: &str,
        data: OwnedVariant,
        timestamp: u32,
    ) -> zbus::fdo::Result<()> {
        let _ = (data, timestamp);
        if !matches!(id, ITEM_ROOT | 1..=8) {
            return Err(FdoError::InvalidArgs("id not found".to_owned()));
        }
        if event_id == "clicked" {
            dispatch_menu_click(id, &self.actions_tx);
        }
        Ok(())
    }

    fn event_group(
        &self,
        events: Vec<(i32, String, OwnedVariant, u32)>,
    ) -> zbus::fdo::Result<Vec<i32>> {
        if events.is_empty() {
            return Err(FdoError::InvalidArgs("empty events".to_owned()));
        }
        let mut not_found = Vec::new();
        let total = events.len();
        for (id, event_id, _data, _timestamp) in events {
            if matches!(id, ITEM_ROOT | 1..=8) {
                if event_id == "clicked" {
                    dispatch_menu_click(id, &self.actions_tx);
                }
            } else {
                not_found.push(id);
            }
        }
        if not_found.len() == total {
            Err(FdoError::InvalidArgs("no valid menu item id".to_owned()))
        } else {
            Ok(not_found)
        }
    }

    fn about_to_show(&self, id: i32) -> zbus::fdo::Result<bool> {
        if matches!(id, ITEM_ROOT | 1..=8) {
            Ok(false)
        } else {
            Err(FdoError::InvalidArgs("id not found".to_owned()))
        }
    }

    fn about_to_show_group(&self, ids: Vec<i32>) -> zbus::fdo::Result<(Vec<i32>, Vec<i32>)> {
        let not_found: Vec<i32> = ids
            .iter()
            .copied()
            .filter(|&id| !matches!(id, ITEM_ROOT | 1..=8))
            .collect();
        if !ids.is_empty() && not_found.len() == ids.len() {
            Err(FdoError::InvalidArgs("no valid menu item id".to_owned()))
        } else {
            Ok((Vec::new(), not_found))
        }
    }

    #[zbus(property)]
    fn version(&self) -> u32 {
        3
    }

    #[zbus(property)]
    fn text_direction(&self) -> &'static str {
        "ltr"
    }

    #[zbus(property)]
    fn status(&self) -> &'static str {
        "normal"
    }

    #[zbus(property)]
    fn icon_theme_path(&self) -> Vec<String> {
        Vec::new()
    }

    #[zbus(signal)]
    async fn items_properties_updated(
        emitter: &SignalEmitter<'_>,
        updated_props: Vec<(i32, PropsMap)>,
        removed_props: Vec<(i32, Vec<String>)>,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn layout_updated(
        emitter: &SignalEmitter<'_>,
        revision: u32,
        parent: i32,
    ) -> zbus::Result<()>;
}

fn dispatch_menu_click(id: i32, actions_tx: &mpsc::Sender<TrayAction>) {
    let action = match id {
        ITEM_PAIRING => Some(TrayAction::OpenPairing),
        ITEM_REFRESH_DB => Some(TrayAction::RefreshDb),
        ITEM_AUTOSTART => Some(TrayAction::ToggleAutostart),
        ITEM_QUIT => Some(TrayAction::Quit),
        _ => None,
    };
    if let Some(act) = action {
        let _ = actions_tx.try_send(act);
    }
}

fn build_layout(
    snap: &StatusSnapshot,
    parent_id: i32,
    include_children: bool,
    property_names: &[String],
) -> Option<MenuItemLayout> {
    let properties = build_menu_properties(snap, parent_id, property_names)?;
    let mut children = Vec::new();
    if parent_id == ITEM_ROOT && include_children {
        for child_id in ALL_MENU_IDS {
            let child_props = build_menu_properties(snap, child_id, property_names)?;
            let node = MenuItemLayout {
                id: child_id,
                properties: child_props,
                children: Vec::new(),
            };
            children.push(node.into_variant().ok()?);
        }
    }
    Some(MenuItemLayout {
        id: parent_id,
        properties,
        children,
    })
}

fn build_menu_properties(
    snap: &StatusSnapshot,
    id: i32,
    property_names: &[String],
) -> Option<PropsMap> {
    let mut props = PropsMap::new();
    match id {
        ITEM_ROOT => {
            props.insert(
                "children-display".to_owned(),
                OwnedVariant::from(Str::from("submenu")),
            );
        }
        ITEM_STATUS => {
            insert_label(&mut props, format_status_line(snap));
            props.insert("enabled".to_owned(), OwnedVariant::from(false));
        }
        ITEM_DETAIL => {
            insert_label(&mut props, format_detail_line(snap));
            props.insert("enabled".to_owned(), OwnedVariant::from(false));
        }
        ITEM_SEP_TOP | ITEM_SEP_BOTTOM => {
            props.insert(
                "type".to_owned(),
                OwnedVariant::from(Str::from("separator")),
            );
        }
        ITEM_PAIRING => {
            let label = if let Some(ref pin) = snap.pairing_pin {
                format!(
                    "Pairing PIN: {} ({}s left)",
                    format_pin(pin),
                    snap.pairing_secs_left
                )
            } else {
                "Open Pairing Window (5 min)".to_owned()
            };
            insert_label(&mut props, label);
        }
        ITEM_REFRESH_DB => {
            insert_label(&mut props, "Refresh Discord Games DB".to_owned());
        }
        ITEM_AUTOSTART => {
            insert_label(&mut props, "Auto-Start on Login".to_owned());
            props.insert(
                "toggle-type".to_owned(),
                OwnedVariant::from(Str::from("checkmark")),
            );
            props.insert(
                "toggle-state".to_owned(),
                OwnedVariant::from(i32::from(snap.autostart_enabled)),
            );
        }
        ITEM_QUIT => {
            insert_label(&mut props, "Quit".to_owned());
        }
        _ => return None,
    }

    if !property_names.is_empty() {
        props.retain(|k, _| property_names.iter().any(|name| name == k));
    }
    Some(props)
}

fn insert_label(props: &mut PropsMap, label: String) {
    props.insert("label".to_owned(), OwnedVariant::from(Str::from(label)));
}

async fn register_with_watcher(conn: &Connection, bus_name: &str) {
    let proxy = match StatusNotifierWatcherProxy::builder(conn)
        .cache_properties(CacheProperties::No)
        .build()
        .await
    {
        Ok(p) => p,
        Err(err) => {
            debug!(error = %err, "failed to build StatusNotifierWatcher proxy");
            return;
        }
    };
    if let Err(err) = proxy.register_status_notifier_item(bus_name).await {
        debug!(error = %err, "failed registering StatusNotifierItem with watcher");
    }
}

async fn next_stream_item<S>(stream: &mut S) -> Option<S::Item>
where
    S: Stream + Unpin,
{
    std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await
}

pub async fn spawn(
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<TrayAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    let bus_name = format!("org.kde.StatusNotifierItem-{}-1", std::process::id());
    let revision = Arc::new(AtomicU32::new(1));

    let sni = SniItem {
        state: Arc::clone(&state),
    };
    let menu = DbusMenu {
        state: Arc::clone(&state),
        actions_tx,
        revision: Arc::clone(&revision),
    };

    let conn = connection::Builder::session()
        .name(bus_name.as_str())
        .serve_at(SNI_OBJECT_PATH, sni)
        .serve_at(MENU_OBJECT_PATH, menu)
        .build()
        .await
        .map_err(|err| anyhow!("failed to connect to session D-Bus: {err}"))?;

    register_with_watcher(&conn, &bus_name).await;

    let mut rx = state.subscribe();
    let conn_ref = conn.clone();
    tokio::spawn(async move {
        let mut owner_changes = match DBusProxy::new(&conn_ref).await {
            Ok(dbus_proxy) => dbus_proxy
                .receive_name_owner_changed_with_args(&[(0, WATCHER_SERVICE)])
                .await
                .ok(),
            Err(err) => {
                warn!(error = %err, "failed to subscribe to StatusNotifierWatcher changes");
                None
            }
        };

        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    drop(conn_ref);
                    break;
                },
                changed = rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let rev = revision.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
                    if let Ok(emitter) = SignalEmitter::new(&conn_ref, SNI_OBJECT_PATH) {
                        let _ = SniItem::new_icon(&emitter).await;
                        let _ = SniItem::new_tool_tip(&emitter).await;
                    }
                    if let Ok(emitter) = SignalEmitter::new(&conn_ref, MENU_OBJECT_PATH) {
                        let _ = DbusMenu::layout_updated(&emitter, rev, ITEM_ROOT).await;
                    }
                },
                signal = async {
                    match owner_changes.as_mut() {
                        Some(stream) => next_stream_item(stream).await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some(msg) = signal
                        && let Ok(args) = msg.args()
                        && args.new_owner.is_some()
                    {
                        register_with_watcher(&conn_ref, &bus_name).await;
                    }
                },
            }
        }
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use zbus::wire::serialized::Context;
    use zbus::wire::{
        LE,
        to_bytes,
    };

    use super::*;

    #[test]
    fn builds_menu_properties_and_filters() {
        let snap = StatusSnapshot {
            deck_connected: true,
            matched_game: Some("Portal 2".to_owned()),
            pairing_pin: Some("123456".to_owned()),
            pairing_secs_left: 90,
            autostart_enabled: true,
            ..StatusSnapshot::default()
        };

        let root_props = build_menu_properties(&snap, ITEM_ROOT, &[]).expect("root props");
        assert!(root_props.contains_key("children-display"));

        let pair_props = build_menu_properties(&snap, ITEM_PAIRING, &[]).expect("pairing props");
        assert!(pair_props.contains_key("label"));

        let auto_props = build_menu_properties(&snap, ITEM_AUTOSTART, &["toggle-state".to_owned()])
            .expect("filtered autostart props");
        assert_eq!(auto_props.len(), 1);
        assert!(auto_props.contains_key("toggle-state"));

        assert!(build_menu_properties(&snap, 999, &[]).is_none());
    }

    #[test]
    fn dispatches_menu_clicks_to_tray_actions() {
        let (tx, mut rx) = mpsc::channel(8);
        dispatch_menu_click(ITEM_STATUS, &tx);
        dispatch_menu_click(ITEM_PAIRING, &tx);
        dispatch_menu_click(ITEM_REFRESH_DB, &tx);
        dispatch_menu_click(ITEM_AUTOSTART, &tx);
        dispatch_menu_click(ITEM_QUIT, &tx);

        assert_eq!(rx.try_recv().expect("pairing"), TrayAction::OpenPairing);
        assert_eq!(rx.try_recv().expect("refresh"), TrayAction::RefreshDb);
        assert_eq!(
            rx.try_recv().expect("autostart"),
            TrayAction::ToggleAutostart
        );
        assert_eq!(rx.try_recv().expect("quit"), TrayAction::Quit);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn serializes_dbusmenu_layout_wire_format() {
        let snap = StatusSnapshot::default();
        let layout = build_layout(&snap, ITEM_ROOT, true, &[]).expect("root layout");
        assert_eq!(layout.children.len(), ALL_MENU_IDS.len());
        let encoded = to_bytes(Context::new(LE, 0), &(1_u32, layout)).expect("encode layout");
        assert!(!encoded.is_empty());
    }
}
