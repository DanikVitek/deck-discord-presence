import {
  addEventListener,
  callable,
  removeEventListener,
} from "@decky/api";

export type OsKind = "linux" | "windows" | "macos" | "other";

export type ConnectionState =
  | "not_paired"
  | "disabled"
  | "disconnected"
  | "connecting"
  | "connected";

export interface GameInfo {
  app_id?: number;
  name: string;
  install_dir?: string;
  exe_path: string;
  exe_name: string;
  is_proton: boolean;
  is_non_steam: boolean;
  launch_args?: string[];
}

export interface ConfigView {
  enabled: boolean;
  stub_relay_enabled: boolean;
  ipc_tunnel_enabled: boolean;
  proton_auto_bridge: boolean;
  poll_interval_ms: number;
  paired: boolean;
  pc_host?: string;
  pc_port: number;
  pc_hostname?: string;
  pc_os?: OsKind;
  device_name: string;
  ipc_bridge_port: number;
  ignored_exes: string[];
}

export interface ConfigPatch {
  enabled?: boolean;
  stub_relay_enabled?: boolean;
  ipc_tunnel_enabled?: boolean;
  proton_auto_bridge?: boolean;
  poll_interval_ms?: number;
  ipc_bridge_port?: number;
  device_name?: string;
}

export type PcPresenceState =
  | { mode: "idle" }
  | { mode: "unmatched" }
  | { mode: "stub"; game_name: string; discord_app_id?: string; stub_path: string }
  | { mode: "rpc_fallback"; game_name: string; discord_app_id: string }
  | { mode: "paused_for_sdk_ipc"; game_name: string; discord_app_id: string }
  | { mode: "launch_failed"; game_name: string; discord_app_id?: string };

export interface PcStatusSnapshot {
  presence: PcPresenceState;
  ipc_active_channels: number;
  detectable_db_count: number;
}

export interface ConnectedPeer {
  hostname: string;
  os: OsKind;
}

export interface DeckStateSnapshot {
  connection_state: ConnectionState;
  last_error?: string;
  config: ConfigView;
  connected_peer?: ConnectedPeer;
  active_game?: GameInfo;
  pc_status?: PcStatusSnapshot;
  local_ipc_clients: number;
  ipc_socket_path?: string;
  proton_launch_option: string;
  proton_bridge_available: boolean;
}

export interface DiscoveredPc {
  pc_id: string;
  hostname: string;
  ip: string;
  tcp_port: number;
  os: OsKind;
  pairing_open: boolean;
}

export const getState = callable<[], DeckStateSnapshot>("get_state");
export const updateConfig = callable<[patch: ConfigPatch], DeckStateSnapshot>(
  "update_config",
);
export const discoverPcs = callable<[], DiscoveredPc[]>("discover_pcs");
export const pairPc = callable<
  [host: string, port: number, pin: string],
  DeckStateSnapshot
>("pair_pc");
export const connectManual = callable<
  [host: string, port: number, token: string],
  DeckStateSnapshot
>("connect_manual");
export const unpairPc = callable<[], DeckStateSnapshot>("unpair_pc");
export const refreshPcDb = callable<[], { requested: boolean }>("refresh_pc_db");
export const getLaunchOptionCmd = callable<[], { command: string }>(
  "get_launch_option_cmd",
);
export const restartDaemon = callable<[], DeckStateSnapshot>("restart_daemon");

export function subscribeStateChanged(
  handler: (snapshot: DeckStateSnapshot) => void,
): () => void {
  const listener = addEventListener<[snapshot: DeckStateSnapshot]>(
    "state_changed",
    (snapshot) => {
      handler(snapshot);
    },
  );
  return () => {
    removeEventListener("state_changed", listener);
  };
}
