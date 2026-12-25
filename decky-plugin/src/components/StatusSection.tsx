import { Field, PanelSection, PanelSectionRow } from "@decky/ui";
import React, { FC } from "react";

import { ConnectionState, DeckStateSnapshot } from "../backend";

interface StatusSectionProps {
  state: DeckStateSnapshot;
}

function formatConnectionBadge(status: ConnectionState): {
  label: string;
  color: string;
} {
  switch (status) {
    case "connected":
      return { label: "Connected", color: "#43b581" };
    case "connecting":
      return { label: "Connecting…", color: "#faa61a" };
    case "disconnected":
      return { label: "Reconnecting…", color: "#f04747" };
    case "disabled":
      return { label: "Disabled", color: "#8e9297" };
    case "not_paired":
      return { label: "Not Paired", color: "#faa61a" };
  }
}

export const StatusSection: FC<StatusSectionProps> = ({ state }) => {
  const badge = formatConnectionBadge(state.connection_state);
  const peerHostname = state.connected_peer?.hostname ?? state.config.pc_hostname;
  const peerOs = state.connected_peer?.os ?? state.config.pc_os;
  const pcLabel = peerHostname
    ? `${peerHostname}${peerOs ? ` (${peerOs})` : ""}`
    : state.config.pc_host ?? "None";

  const gameLabel = state.active_game
    ? `${state.active_game.name} ${state.active_game.is_proton ? "[Proton]" : "[Native]"}`
    : "Idle";

  const pcStatus = state.pc_status;
  const presence = pcStatus?.presence;

  let activityLabel = "Idle";
  let discordAppId: string | undefined;
  if (presence) {
    switch (presence.mode) {
      case "idle":
        activityLabel =
          state.active_game && !state.config.stub_relay_enabled
            ? "Stub Relay Disabled"
            : "Idle";
        break;
      case "unmatched":
        activityLabel = "Unmatched";
        break;
      case "stub":
        activityLabel = `${presence.game_name} (Stub)`;
        discordAppId = presence.discord_app_id;
        break;
      case "rpc_fallback":
        activityLabel = `${presence.game_name} (RPC)`;
        discordAppId = presence.discord_app_id;
        break;
      case "paused_for_sdk_ipc":
        activityLabel = `${presence.game_name} (SDK IPC)`;
        discordAppId = presence.discord_app_id;
        break;
      case "launch_failed":
        activityLabel = `${presence.game_name} (Launch Failed)`;
        discordAppId = presence.discord_app_id;
        break;
    }
  } else if (state.active_game) {
    activityLabel = state.config.stub_relay_enabled ? "Waiting for PC" : "Stub Relay Disabled";
  }

  return (
    <PanelSection title="Relay Status">
      <PanelSectionRow>
        <Field label="Connection">
          <span style={{ color: badge.color, fontWeight: 600 }}>
            {badge.label}
          </span>
        </Field>
      </PanelSectionRow>
      <PanelSectionRow>
        <Field label="Paired PC">{pcLabel}</Field>
      </PanelSectionRow>
      <PanelSectionRow>
        <Field label="Deck Game" description={state.active_game?.exe_name}>
          {gameLabel}
        </Field>
      </PanelSectionRow>
      <PanelSectionRow>
        <Field
          label="Discord Activity"
          description={discordAppId ? `App ID: ${discordAppId}` : undefined}
        >
          {activityLabel}
        </Field>
      </PanelSectionRow>
      <PanelSectionRow>
        <Field
          label="SDK IPC Tunnel"
          description={state.ipc_socket_path ?? "Socket inactive"}
        >
          {pcStatus?.ipc_active_channels ?? 0} active / {state.local_ipc_clients} local
        </Field>
      </PanelSectionRow>
      {state.last_error && (
        <PanelSectionRow>
          <div style={{ color: "#f04747", fontSize: "12px" }}>
            {state.last_error}
          </div>
        </PanelSectionRow>
      )}
    </PanelSection>
  );
};
