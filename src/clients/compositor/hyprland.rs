#[cfg(feature = "bindmode+hyprland")]
use super::{BindModeClient, BindModeUpdate};
#[cfg(feature = "keyboard+hyprland")]
use super::{KeyboardLayoutClient, KeyboardLayoutUpdate};
#[cfg(feature = "workspaces+hyprland")]
use super::{Visibility, Workspace, WorkspaceUpdate};
use crate::channels::SyncSenderExt;
use crate::{arc_mut, lock, spawn_blocking};
#[cfg(feature = "keyboard+hyprland")]
use hyprland::ctl::switch_xkb_layout;
#[cfg(feature = "keyboard+hyprland")]
use hyprland::data::Devices;
#[cfg(feature = "workspaces+hyprland")]
use hyprland::dispatch::{Dispatch, DispatchType, WorkspaceIdentifierWithSpecial};
#[cfg(feature = "keyboard+hyprland")]
use hyprland::prelude::*;
use serde::Deserialize;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast::{Receiver, Sender, channel};
use tracing::{debug, error, info, warn};

#[derive(Debug)]
struct TxRx<T> {
    tx: Sender<T>,
    _rx: Receiver<T>,
}
impl<T: Clone> TxRx<T> {
    fn new() -> Self {
        let (tx, rx) = channel(16);
        Self { tx, _rx: rx }
    }
}

#[derive(Debug)]
pub struct Client {
    #[cfg(feature = "workspaces+hyprland")]
    workspace: TxRx<WorkspaceUpdate>,

    #[cfg(feature = "workspaces+hyprland")]
    use_lua_dispatch: bool,

    #[cfg(feature = "workspaces+hyprland")]
    special_names: Arc<Mutex<HashMap<i64, String>>>,

    #[cfg(feature = "keyboard+hyprland")]
    keyboard_layout: TxRx<KeyboardLayoutUpdate>,

    #[cfg(feature = "bindmode+hyprland")]
    bindmode: TxRx<BindModeUpdate>,
}

impl Client {
    pub(crate) fn new() -> Self {
        let instance = Self {
            #[cfg(feature = "workspaces+hyprland")]
            workspace: TxRx::new(),
            #[cfg(feature = "workspaces+hyprland")]
            use_lua_dispatch: detect_lua_config(),
            #[cfg(feature = "workspaces+hyprland")]
            special_names: arc_mut!(HashMap::new()),
            #[cfg(feature = "keyboard+hyprland")]
            keyboard_layout: TxRx::new(),
            #[cfg(feature = "bindmode+hyprland")]
            bindmode: TxRx::new(),
        };

        instance.listen_events();
        instance
    }

    fn listen_events(&self) {
        info!("Starting Hyprland native socket2 event listener");

        #[cfg(feature = "workspaces+hyprland")]
        let workspace_tx = self.workspace.tx.clone();
        #[cfg(feature = "workspaces+hyprland")]
        let special_names = self.special_names.clone();

        #[cfg(feature = "keyboard+hyprland")]
        let keyboard_layout_tx = self.keyboard_layout.tx.clone();

        #[cfg(feature = "bindmode+hyprland")]
        let bindmode_tx = self.bindmode.tx.clone();

        spawn_blocking(move || {
            #[cfg(feature = "workspaces+hyprland")]
            let mut active: Option<Workspace> = Self::get_active_workspace(&special_names)
                .map_err(|err| error!("Failed to get active workspace: {err:#}"))
                .ok();

            loop {
                let path = match hypr_socket_path(".socket2.sock") {
                    Ok(p) => p,
                    Err(err) => {
                        error!("Failed to resolve Hyprland socket2 path: {err:#}");
                        std::thread::sleep(Duration::from_secs(1));
                        continue;
                    }
                };

                let stream = match UnixStream::connect(&path) {
                    Ok(s) => s,
                    Err(err) => {
                        error!("Failed to connect to Hyprland socket2 ({path}): {err:#}");
                        std::thread::sleep(Duration::from_secs(1));
                        continue;
                    }
                };

                let mut reader = BufReader::new(stream);
                let mut line = String::new();

                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) => {
                            warn!("Hyprland socket2 closed; reconnecting");
                            break;
                        }
                        Ok(_) => {
                            let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                            let Some((event, payload)) = trimmed.split_once(">>") else {
                                continue;
                            };

                            #[cfg(feature = "workspaces+hyprland")]
                            Self::handle_workspace_event(
                                event,
                                payload,
                                &mut active,
                                &special_names,
                                &workspace_tx,
                            );

                            #[cfg(feature = "keyboard+hyprland")]
                            if event == "activelayout" {
                                if let Some((_, layout)) = payload.split_once(',') {
                                    debug!("Received layout: {layout:?}");
                                    keyboard_layout_tx
                                        .send_expect(KeyboardLayoutUpdate(layout.to_string()));
                                }
                            }

                            #[cfg(feature = "bindmode+hyprland")]
                            if event == "submap" {
                                debug!("Received bind mode: {payload:?}");
                                bindmode_tx.send_expect(BindModeUpdate {
                                    name: payload.to_string(),
                                    pango_markup: false,
                                });
                            }
                        }
                        Err(err) => {
                            error!("Error reading Hyprland socket2: {err:#}");
                            break;
                        }
                    }
                }

                std::thread::sleep(Duration::from_millis(250));
            }
        });
    }

    #[cfg(feature = "workspaces+hyprland")]
    fn handle_workspace_event(
        event: &str,
        payload: &str,
        active: &mut Option<Workspace>,
        special_names: &Arc<Mutex<HashMap<i64, String>>>,
        tx: &Sender<WorkspaceUpdate>,
    ) {
        match event {
            "createworkspace" | "createworkspacev2" => {
                let (_, name) = parse_ws_event_payload(event, payload);
                debug!("Added workspace: {name}");
                match Self::get_workspace(name, active.as_ref(), special_names) {
                    Ok(Some(ws)) => tx.send_expect(WorkspaceUpdate::Add(ws)),
                    Err(e) => error!("Failed to get workspace '{name}': {e:#}"),
                    Ok(None) => {}
                }
            }
            "workspace" | "workspacev2" => {
                let (_, name) = parse_ws_event_payload(event, payload);
                debug!("Received workspace change -> {name}");
                match Self::get_workspace(name, active.as_ref(), special_names) {
                    Ok(Some(ws)) if !ws.visibility.is_focused() => {
                        Self::send_focus_change(active, ws, tx);
                    }
                    Err(e) => error!("Failed to get workspace '{name}': {e:#}"),
                    _ => {}
                }
            }
            "focusedmon" | "focusedmonv2" => {
                let Some((_, ws_part)) = payload.split_once(',') else {
                    return;
                };
                // focusedmonv2 is `MON,WS_ID` or `MON,WS_NAME`; focusedmon is `MON,WS_NAME`
                debug!("Received active monitor change -> {ws_part}");
                match Self::get_workspace(ws_part, active.as_ref(), special_names) {
                    Ok(Some(ws)) if !ws.visibility.is_focused() => {
                        Self::send_focus_change(active, ws, tx);
                    }
                    Err(e) => error!("Failed to get workspace '{ws_part}': {e:#}"),
                    _ => {}
                }
            }
            "moveworkspace" | "moveworkspacev2" => {
                // moveworkspace: WS_NAME,MON_NAME
                // moveworkspacev2: WS_ID,WS_NAME,MON_NAME
                let name = if event == "moveworkspacev2" {
                    payload.split(',').nth(1).unwrap_or("")
                } else {
                    payload.split(',').next().unwrap_or("")
                };
                if name.is_empty() {
                    return;
                }
                debug!("Received workspace move -> {name}");
                match Self::get_workspace(name, active.as_ref(), special_names) {
                    Ok(Some(ws)) => {
                        tx.send_expect(WorkspaceUpdate::Move(ws.clone()));
                        if !ws.visibility.is_focused() {
                            Self::send_focus_change(active, ws, tx);
                        }
                    }
                    Err(e) => error!("Failed to get workspace '{name}': {e:#}"),
                    Ok(None) => {}
                }
            }
            "renameworkspace" => {
                let Some((id_str, new_name)) = payload.split_once(',') else {
                    return;
                };
                if let Ok(id) = id_str.parse::<i64>() {
                    tx.send_expect(WorkspaceUpdate::Rename {
                        id,
                        name: new_name.to_string(),
                    });
                }
            }
            "destroyworkspace" | "destroyworkspacev2" => {
                let (id_opt, name) = parse_ws_event_payload(event, payload);
                let id = id_opt.unwrap_or_else(|| stable_special_id(name));
                debug!("Received workspace destroy: id={id} name={name}");
                tx.send_expect(WorkspaceUpdate::Remove(id));
            }
            "activespecial" | "activespecialv2" => {
                // activespecial: WS_NAME,MON_NAME (WS_NAME empty when closed)
                // activespecialv2: WS_ID,WS_NAME,MON_NAME
                let name = if event == "activespecialv2" {
                    payload.split(',').nth(1).unwrap_or("")
                } else {
                    payload.split(',').next().unwrap_or("")
                };
                if !name.is_empty() {
                    if let Ok(Some(ws)) = Self::get_workspace(name, active.as_ref(), special_names)
                    {
                        tx.send_expect(WorkspaceUpdate::Add(ws));
                    }
                }
            }
            "urgent" => {
                let addr = format!("0x{payload}");
                match hypr_json::<Vec<RawClient>>("clients") {
                    Ok(clients) => {
                        if let Some(c) = clients
                            .iter()
                            .find(|c| c.address == addr || c.address == payload)
                        {
                            let cid = c
                                .workspace
                                .id
                                .unwrap_or_else(|| stable_special_id(&c.workspace.name));
                            let is_focused = active.as_ref().is_some_and(|w| w.id == cid);
                            if !is_focused {
                                tx.send_expect(WorkspaceUpdate::Urgent {
                                    id: cid,
                                    urgent: true,
                                });
                            }
                        }
                    }
                    Err(err) => error!("Failed to get clients: {err:#}"),
                }
            }
            _ => {}
        }
    }

    #[cfg(feature = "workspaces+hyprland")]
    fn send_focus_change(
        prev_workspace: &mut Option<Workspace>,
        workspace: Workspace,
        tx: &Sender<WorkspaceUpdate>,
    ) {
        tx.send_expect(WorkspaceUpdate::Focus {
            old: prev_workspace.take(),
            new: workspace.clone(),
        });

        tx.send_expect(WorkspaceUpdate::Urgent {
            id: workspace.id,
            urgent: false,
        });

        prev_workspace.replace(workspace);
    }

    #[cfg(feature = "workspaces+hyprland")]
    fn get_workspace(
        name_or_id: &str,
        active: Option<&Workspace>,
        special_names: &Arc<Mutex<HashMap<i64, String>>>,
    ) -> std::result::Result<Option<Workspace>, Box<dyn std::error::Error>> {
        let workspaces: Vec<RawWorkspace> = hypr_json("workspaces")?;
        let monitors: Vec<RawMonitor> = hypr_json("monitors").unwrap_or_default();
        let active_name = active.map(|w| w.name.as_str());

        let found = workspaces.into_iter().find(|w| {
            w.name == name_or_id
                || w.address.as_deref() == Some(name_or_id)
                || w.id.is_some_and(|id| id.to_string() == name_or_id)
        });

        Ok(found.map(|w| raw_to_workspace(w, active_name, &monitors, special_names)))
    }

    #[cfg(feature = "workspaces+hyprland")]
    fn get_active_workspace(
        special_names: &Arc<Mutex<HashMap<i64, String>>>,
    ) -> std::result::Result<Workspace, Box<dyn std::error::Error>> {
        let w: RawWorkspace = hypr_json("activeworkspace")?;
        let monitors: Vec<RawMonitor> = hypr_json("monitors").unwrap_or_default();
        let active_name = w.name.clone();
        Ok(raw_to_workspace(
            w,
            Some(active_name.as_str()),
            &monitors,
            special_names,
        ))
    }
}

#[cfg(feature = "workspaces+hyprland")]
impl super::WorkspaceClient for Client {
    fn focus(&self, id: i64) {
        let special = lock!(self.special_names).get(&id).cloned();

        let res = if let Some(special_name) = special {
            let short = special_name
                .strip_prefix("special:")
                .unwrap_or(&special_name);
            if self.use_lua_dispatch {
                let arg = format!("hl.dsp.workspace.toggle_special(\"{short}\")");
                Dispatch::call(DispatchType::Custom(&arg, ""))
            } else {
                Dispatch::call(DispatchType::ToggleSpecialWorkspace(Some(
                    short.to_string(),
                )))
            }
        } else if self.use_lua_dispatch {
            let arg = format!("{{workspace=\"{id}\"}}");
            Dispatch::call(DispatchType::Custom("hl.dsp.focus", &arg))
        } else {
            let identifier = WorkspaceIdentifierWithSpecial::Id(id as i32);
            Dispatch::call(DispatchType::Workspace(identifier))
        };

        if let Err(e) = res {
            error!("Couldn't focus workspace '{id}': {e:#}");
        }
    }

    fn subscribe(&self) -> Receiver<WorkspaceUpdate> {
        let rx = self.workspace.tx.subscribe();

        let active_name = hypr_json::<RawWorkspace>("activeworkspace")
            .ok()
            .map(|w| w.name);
        let monitors = hypr_json::<Vec<RawMonitor>>("monitors").unwrap_or_default();

        match hypr_json::<Vec<RawWorkspace>>("workspaces") {
            Ok(workspaces) => {
                let workspaces = workspaces
                    .into_iter()
                    .map(|w| {
                        raw_to_workspace(w, active_name.as_deref(), &monitors, &self.special_names)
                    })
                    .collect();

                self.workspace
                    .tx
                    .send_expect(WorkspaceUpdate::Init(workspaces));
            }
            Err(e) => {
                error!("Failed to get workspaces: {e:#}");
            }
        }

        rx
    }
}

#[cfg(feature = "keyboard+hyprland")]
impl KeyboardLayoutClient for Client {
    fn set_next_active(&self) {
        let Ok(devices) = Devices::get() else {
            error!("Failed to get devices");
            return;
        };

        let device = devices
            .keyboards
            .iter()
            .find(|k| k.main)
            .map(|k| k.name.clone());

        if let Some(device) = device {
            if let Err(e) =
                switch_xkb_layout::call(device, switch_xkb_layout::SwitchXKBLayoutCmdTypes::Next)
            {
                error!("Failed to switch keyboard layout due to Hyprland error: {e}");
            }
        } else {
            error!("Failed to get keyboard device from hyprland");
        }
    }

    fn subscribe(&self) -> Receiver<KeyboardLayoutUpdate> {
        let rx = self.keyboard_layout.tx.subscribe();

        match Devices::get().map(|devices| {
            devices
                .keyboards
                .iter()
                .find(|k| k.main)
                .map(|k| k.active_keymap.clone())
        }) {
            Ok(Some(layout)) => {
                self.keyboard_layout
                    .tx
                    .send_expect(KeyboardLayoutUpdate(layout));
            }
            Ok(None) => error!("Failed to get current keyboard layout hyprland"),
            Err(err) => error!("Failed to get devices: {err:#?}"),
        }

        rx
    }
}

#[cfg(feature = "bindmode+hyprland")]
impl BindModeClient for Client {
    fn subscribe(&self) -> super::Result<Receiver<BindModeUpdate>> {
        Ok(self.bindmode.tx.subscribe())
    }
}

fn hypr_socket_path(sock: &str) -> std::result::Result<String, Box<dyn std::error::Error>> {
    let runtime_dir = std::env::var("XDG_RUNTIME_DIR")
        .or_else(|_| std::env::var("UID").map(|uid| format!("/run/user/{uid}")))?;
    let instance = std::env::var("HYPRLAND_INSTANCE_SIGNATURE")?;
    Ok(format!("{runtime_dir}/hypr/{instance}/{sock}"))
}

fn hypr_json<T: serde::de::DeserializeOwned>(
    cmd: &str,
) -> std::result::Result<T, Box<dyn std::error::Error>> {
    let socket_path = hypr_socket_path(".socket.sock")?;
    let mut stream = UnixStream::connect(socket_path)?;
    stream.write_all(format!("j/{cmd}").as_bytes())?;

    let mut response = String::new();
    stream.read_to_string(&mut response)?;

    Ok(serde_json::from_str::<T>(&response)?)
}

#[cfg(feature = "workspaces+hyprland")]
#[derive(Deserialize)]
struct HyprlandStatus {
    #[serde(rename = "configProvider")]
    config_provider: String,
}

#[cfg(feature = "workspaces+hyprland")]
fn detect_lua_config() -> bool {
    match hypr_json::<HyprlandStatus>("status") {
        Ok(status) => status.config_provider == "lua",
        Err(err) => {
            warn!("Failed to detect Hyprland config provider, assuming legacy: {err}");
            false
        }
    }
}

#[cfg(feature = "workspaces+hyprland")]
#[derive(Deserialize, Default)]
struct RawWorkspaceRef {
    #[serde(default)]
    id: Option<i64>,
    #[serde(default)]
    name: String,
}

#[cfg(feature = "workspaces+hyprland")]
#[derive(Deserialize)]
struct RawWorkspace {
    #[serde(default)]
    id: Option<i64>,
    #[serde(default)]
    address: Option<String>,
    #[serde(default, rename = "type")]
    ws_type: Option<String>,
    #[serde(default)]
    name: String,
    #[serde(default)]
    monitor: String,
}

#[cfg(feature = "workspaces+hyprland")]
#[derive(Deserialize)]
struct RawMonitor {
    #[serde(default, rename = "activeWorkspace")]
    active_workspace: RawWorkspaceRef,
    #[serde(default, rename = "specialWorkspace")]
    special_workspace: RawWorkspaceRef,
}

#[cfg(feature = "workspaces+hyprland")]
#[derive(Deserialize)]
struct RawClient {
    #[serde(default)]
    address: String,
    #[serde(default)]
    workspace: RawWorkspaceRef,
}

#[cfg(feature = "workspaces+hyprland")]
fn stable_special_id(name: &str) -> i64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    name.hash(&mut hasher);
    -1 - ((hasher.finish() % 900_000) as i64)
}

#[cfg(feature = "workspaces+hyprland")]
fn parse_ws_event_payload<'a>(event: &str, payload: &'a str) -> (Option<i64>, &'a str) {
    if event.ends_with("v2") {
        if let Some((id_str, name)) = payload.split_once(',') {
            return (id_str.parse::<i64>().ok(), name);
        }
    }
    (payload.parse::<i64>().ok(), payload)
}

#[cfg(feature = "workspaces+hyprland")]
fn raw_to_workspace(
    w: RawWorkspace,
    active_name: Option<&str>,
    monitors: &[RawMonitor],
    special_names: &Arc<Mutex<HashMap<i64, String>>>,
) -> Workspace {
    let is_special =
        w.ws_type.as_deref() == Some("special") || w.name.starts_with("special:");
    let id = w.id.unwrap_or_else(|| stable_special_id(&w.name));

    if is_special {
        lock!(special_names).insert(id, w.name.clone());
    }

    let is_visible = monitors.iter().any(|m| {
        m.active_workspace.name == w.name
            || (w.id.is_some() && m.active_workspace.id == w.id)
            || (!m.special_workspace.name.is_empty() && m.special_workspace.name == w.name)
    });

    let visibility = if active_name == Some(w.name.as_str()) {
        Visibility::focused()
    } else if is_visible {
        Visibility::visible()
    } else {
        Visibility::Hidden
    };

    // Place special workspaces at the end of sorted order
    let index = if is_special { i64::MAX / 2 } else { id };

    Workspace {
        id,
        index,
        name: w.name,
        monitor: w.monitor,
        visibility,
    }
}
