#![expect(
    clippy::disallowed_types,
    reason = "#[zbus::interface] expands to a sibling Interface impl referencing std::collections::HashMap"
)]

use core::future;
use core::pin::Pin;
use core::sync::atomic::{
    AtomicU32,
    Ordering,
};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::process;
use std::sync::Arc;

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
use crate::tray::icon::{
    ICON_SIZE,
    argb_icon,
};
use crate::tray::{
    TrayAction,
    format_detail_line,
    format_pairing_label,
    format_status_line,
    icon_kind_for,
};

const SNI_OBJECT_PATH: &str = "/StatusNotifierItem";
const MENU_OBJECT_PATH: &str = "/MenuBar";
const MENU_PATH: ObjectPath<'static> = ObjectPath::from_static_str_unchecked(MENU_OBJECT_PATH);
const WATCHER_SERVICE: &str = "org.kde.StatusNotifierWatcher";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
enum MenuItemId {
    Root = 0,
    Status = 1,
    Detail = 2,
    SeparatorTop = 3,
    Pairing = 4,
    RefreshDb = 5,
    Autostart = 6,
    SeparatorBottom = 7,
    Quit = 8,
}

impl MenuItemId {
    const ALL: [Self; 9] = [
        Self::Root,
        Self::Status,
        Self::Detail,
        Self::SeparatorTop,
        Self::Pairing,
        Self::RefreshDb,
        Self::Autostart,
        Self::SeparatorBottom,
        Self::Quit,
    ];

    const MENU_ITEMS: [Self; 8] = [
        Self::Status,
        Self::Detail,
        Self::SeparatorTop,
        Self::Pairing,
        Self::RefreshDb,
        Self::Autostart,
        Self::SeparatorBottom,
        Self::Quit,
    ];

    const fn as_i32(self) -> i32 {
        self as i32
    }
}

impl TryFrom<i32> for MenuItemId {
    type Error = ();

    fn try_from(value: i32) -> core::result::Result<Self, Self::Error> {
        Self::ALL
            .into_iter()
            .find(|item| item.as_i32() == value)
            .ok_or(())
    }
}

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
        MENU_PATH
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
        let kind = icon_kind_for(&self.state.borrow_snapshot());
        let size = i32::from(ICON_SIZE);
        vec![(size, size, argb_icon(kind).to_vec())]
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
        let snap = self.state.borrow_snapshot();
        (
            String::new(),
            Vec::new(),
            format_status_line(&snap).into_owned(),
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
        let parent = MenuItemId::try_from(parent_id)
            .map_err(|()| FdoError::InvalidArgs("parentId not found".to_owned()))?;
        let snap = self.state.borrow_snapshot();
        let revision = self.revision.load(Ordering::Relaxed);
        let include_children = recursion_depth != 0;
        let layout = build_layout(&snap, parent, include_children, &property_names);
        drop(snap);
        let layout = layout
            .ok_or_else(|| FdoError::InvalidArgs("failed to serialize menu layout".to_owned()))?;
        Ok((revision, layout))
    }

    fn get_group_properties(
        &self,
        ids: Vec<i32>,
        property_names: Vec<String>,
    ) -> Vec<(i32, PropsMap)> {
        let snap = self.state.borrow_snapshot();
        if ids.is_empty() {
            return MenuItemId::MENU_ITEMS
                .into_iter()
                .map(|item| {
                    (
                        item.as_i32(),
                        build_menu_properties(&snap, item, &property_names),
                    )
                })
                .collect();
        }
        ids.into_iter()
            .filter_map(|id| {
                let item = MenuItemId::try_from(id).ok()?;
                Some((id, build_menu_properties(&snap, item, &property_names)))
            })
            .collect()
    }

    fn get_property(&self, id: i32, name: &str) -> zbus::fdo::Result<OwnedVariant> {
        let item = MenuItemId::try_from(id)
            .map_err(|()| FdoError::InvalidArgs("id not found".to_owned()))?;
        let snap = self.state.borrow_snapshot();
        build_menu_properties(&snap, item, &[name])
            .remove(name)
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
        let item = MenuItemId::try_from(id)
            .map_err(|()| FdoError::InvalidArgs("id not found".to_owned()))?;
        if event_id == "clicked" {
            dispatch_menu_click(item, &self.actions_tx);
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
            if let Ok(item) = MenuItemId::try_from(id) {
                if event_id == "clicked" {
                    dispatch_menu_click(item, &self.actions_tx);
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
        MenuItemId::try_from(id)
            .map(|_| false)
            .map_err(|()| FdoError::InvalidArgs("id not found".to_owned()))
    }

    fn about_to_show_group(&self, ids: Vec<i32>) -> zbus::fdo::Result<(Vec<i32>, Vec<i32>)> {
        let not_found: Vec<i32> = ids
            .iter()
            .copied()
            .filter(|&id| MenuItemId::try_from(id).is_err())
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

fn dispatch_menu_click(item: MenuItemId, actions_tx: &mpsc::Sender<TrayAction>) {
    let action = match item {
        MenuItemId::Pairing => Some(TrayAction::OpenPairing),
        MenuItemId::RefreshDb => Some(TrayAction::RefreshDb),
        MenuItemId::Autostart => Some(TrayAction::ToggleAutostart),
        MenuItemId::Quit => Some(TrayAction::Quit),
        MenuItemId::Root
        | MenuItemId::Status
        | MenuItemId::Detail
        | MenuItemId::SeparatorTop
        | MenuItemId::SeparatorBottom => None,
    };
    if let Some(act) = action {
        let _ = actions_tx.try_send(act);
    }
}

fn build_layout<S: AsRef<str>>(
    snap: &StatusSnapshot,
    parent: MenuItemId,
    include_children: bool,
    property_names: &[S],
) -> Option<MenuItemLayout> {
    let properties = build_menu_properties(snap, parent, property_names);
    let children = if parent == MenuItemId::Root && include_children {
        MenuItemId::MENU_ITEMS
            .into_iter()
            .map(|child| {
                let child_props = build_menu_properties(snap, child, property_names);
                MenuItemLayout {
                    id: child.as_i32(),
                    properties: child_props,
                    children: Vec::new(),
                }
                .into_variant()
                .ok()
            })
            .collect::<Option<Vec<_>>>()?
    } else {
        Vec::new()
    };
    Some(MenuItemLayout {
        id: parent.as_i32(),
        properties,
        children,
    })
}

fn build_menu_properties<S: AsRef<str>>(
    snap: &StatusSnapshot,
    item: MenuItemId,
    property_names: &[S],
) -> PropsMap {
    let wants = |name: &str| {
        property_names.is_empty() || property_names.iter().any(|prop| prop.as_ref() == name)
    };
    let mut props = PropsMap::new();
    match item {
        MenuItemId::Root => {
            if wants("children-display") {
                props.insert(
                    "children-display".to_owned(),
                    OwnedVariant::from(Str::from_static("submenu")),
                );
            }
        }
        MenuItemId::Status => {
            if wants("label") {
                insert_label(&mut props, cow_to_zbus_str(format_status_line(snap)));
            }
            if wants("enabled") {
                props.insert("enabled".to_owned(), OwnedVariant::from(false));
            }
        }
        MenuItemId::Detail => {
            if wants("label") {
                insert_label(&mut props, Str::from(format_detail_line(snap)));
            }
            if wants("enabled") {
                props.insert("enabled".to_owned(), OwnedVariant::from(false));
            }
        }
        MenuItemId::SeparatorTop | MenuItemId::SeparatorBottom => {
            if wants("type") {
                props.insert(
                    "type".to_owned(),
                    OwnedVariant::from(Str::from_static("separator")),
                );
            }
        }
        MenuItemId::Pairing => {
            if wants("label") {
                insert_label(&mut props, cow_to_zbus_str(format_pairing_label(snap)));
            }
        }
        MenuItemId::RefreshDb => {
            if wants("label") {
                insert_label(&mut props, Str::from_static("Refresh Discord Games DB"));
            }
        }
        MenuItemId::Autostart => {
            if wants("label") {
                insert_label(&mut props, Str::from_static("Auto-Start on Login"));
            }
            if wants("toggle-type") {
                props.insert(
                    "toggle-type".to_owned(),
                    OwnedVariant::from(Str::from_static("checkmark")),
                );
            }
            if wants("toggle-state") {
                props.insert(
                    "toggle-state".to_owned(),
                    OwnedVariant::from(i32::from(snap.autostart_enabled)),
                );
            }
        }
        MenuItemId::Quit => {
            if wants("label") {
                insert_label(&mut props, Str::from_static("Quit"));
            }
        }
    }
    props
}

fn cow_to_zbus_str(cow: Cow<'static, str>) -> Str<'static> {
    match cow {
        Cow::Borrowed(s) => Str::from_static(s),
        Cow::Owned(s) => Str::from(s),
    }
}

fn insert_label(props: &mut PropsMap, label: Str<'static>) {
    props.insert("label".to_owned(), OwnedVariant::from(label));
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
    future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await
}

pub async fn spawn(
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<TrayAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    let bus_name = format!("org.kde.StatusNotifierItem-{}-1", process::id());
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
                        let _ = DbusMenu::layout_updated(&emitter, rev, MenuItemId::Root.as_i32())
                            .await;
                    }
                },
                signal = async {
                    match owner_changes.as_mut() {
                        Some(stream) => next_stream_item(stream).await,
                        None => future::pending().await,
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

    const NO_FILTER: &[&str] = &[];

    #[test]
    fn menu_item_id_try_from_round_trips_and_rejects_unknown() {
        for item in MenuItemId::ALL {
            assert_eq!(MenuItemId::try_from(item.as_i32()), Ok(item));
        }
        assert_eq!(MenuItemId::MENU_ITEMS.len(), MenuItemId::ALL.len() - 1);
        assert!(!MenuItemId::MENU_ITEMS.contains(&MenuItemId::Root));
        assert!(MenuItemId::try_from(-1).is_err());
        assert!(MenuItemId::try_from(9).is_err());
        assert!(MenuItemId::try_from(999).is_err());
    }

    #[test]
    fn builds_menu_properties_and_filters() {
        let snap = StatusSnapshot {
            deck_session: Some(crate::state::DeckSessionSnapshot {
                deck_name: "Steam Deck".to_owned(),
                deck_game_name: Some("Portal 2".to_owned()),
                presence: deck_discord_protocol::PcPresenceState::Stub {
                    game_name: "Portal 2".to_owned(),
                    discord_app_id: None,
                    stub_path: "/tmp/portal2".to_owned(),
                },
                ipc_active_channels: 0,
            }),
            pairing: Some(crate::state::PairingStatus {
                pin: "123456".to_owned(),
                secs_left: 90,
            }),
            autostart_enabled: true,
            ..StatusSnapshot::default()
        };

        let root_props = build_menu_properties(&snap, MenuItemId::Root, NO_FILTER);
        assert!(root_props.contains_key("children-display"));

        let pair_props = build_menu_properties(&snap, MenuItemId::Pairing, NO_FILTER);
        assert!(pair_props.contains_key("label"));

        let auto_props = build_menu_properties(&snap, MenuItemId::Autostart, &["toggle-state"]);
        assert_eq!(auto_props.len(), 1);
        assert!(auto_props.contains_key("toggle-state"));
    }

    #[test]
    fn dispatches_menu_clicks_to_tray_actions() {
        let (tx, mut rx) = mpsc::channel(8);
        dispatch_menu_click(MenuItemId::Status, &tx);
        dispatch_menu_click(MenuItemId::Pairing, &tx);
        dispatch_menu_click(MenuItemId::RefreshDb, &tx);
        dispatch_menu_click(MenuItemId::Autostart, &tx);
        dispatch_menu_click(MenuItemId::Quit, &tx);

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
        let layout = build_layout(&snap, MenuItemId::Root, true, NO_FILTER).expect("root layout");
        assert_eq!(layout.children.len(), MenuItemId::MENU_ITEMS.len());
        let encoded = to_bytes(Context::new(LE, 0), &(1_u32, layout)).expect("encode layout");
        assert!(!encoded.is_empty());
    }
}
