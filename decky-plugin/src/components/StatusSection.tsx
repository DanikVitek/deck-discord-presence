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
  const pcLabel = state.config.pc_hostname
    ? `${state.config.pc_hostname}${state.config.pc_os ? ` (${state.config.pc_os})` : ""}`
    : state.config.pc_host ?? "None";

  const gameLabel = state.active_game
    ? `${state.active_game.name} ${state.active_game.is_proton ? "[Proton]" : "[Native]"}`
    : "Idle";

  const activityLabel = state.pc_stub_running
    ? `${state.pc_matched_game ?? "Running"} (Stub)`
    : state.pc_rpc_fallback_active
      ? `${state.pc_matched_game ?? "Running"} (RPC)`
      : state.active_game
        ? "Unmatched"
        : "Idle";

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
          description={
            state.pc_discord_app_id
              ? `App ID: ${state.pc_discord_app_id}`
              : undefined
          }
        >
          {activityLabel}
        </Field>
      </PanelSectionRow>
      <PanelSectionRow>
        <Field
          label="SDK IPC Tunnel"
          description={state.ipc_socket_path ?? "Socket inactive"}
        >
          {state.pc_ipc_active_channels} active / {state.local_ipc_clients} local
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
