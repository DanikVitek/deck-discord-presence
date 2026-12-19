import { toaster } from "@decky/api";
import {
  ButtonItem,
  PanelSection,
  PanelSectionRow,
  SliderField,
  ToggleField,
} from "@decky/ui";
import React, { FC } from "react";

import {
  ConfigPatch,
  DeckStateSnapshot,
  refreshPcDb,
  updateConfig,
} from "../backend";

interface SettingsSectionProps {
  state: DeckStateSnapshot;
  onStateChange: (next: DeckStateSnapshot) => void;
}

export const SettingsSection: FC<SettingsSectionProps> = ({
  state,
  onStateChange,
}) => {
  const applyPatch = async (patch: ConfigPatch) => {
    try {
      const next = await updateConfig(patch);
      onStateChange(next);
    } catch (err) {
      toaster.toast({ title: "Update Failed", body: String(err) });
    }
  };

  const handleRefreshDb = async () => {
    try {
      await refreshPcDb();
      toaster.toast({
        title: "Refresh Requested",
        body: "PC daemon is updating Discord's detectable games DB.",
      });
    } catch (err) {
      toaster.toast({ title: "Refresh Failed", body: String(err) });
    }
  };

  return (
    <PanelSection title="Relay Settings">
      <PanelSectionRow>
        <ToggleField
          label="Enable Relay"
          checked={state.config.enabled}
          onChange={(enabled) => applyPatch({ enabled })}
        />
      </PanelSectionRow>
      <PanelSectionRow>
        <ToggleField
          label="Option 2: PC Stub Process"
          description="Official game ID, Quests, offline & non-Steam games."
          checked={state.config.stub_relay_enabled}
          onChange={(stub_relay_enabled) => applyPatch({ stub_relay_enabled })}
        />
      </PanelSectionRow>
      <PanelSectionRow>
        <ToggleField
          label="Option 3: SDK IPC Tunnel"
          description="Forward discord-ipc-0 for live map, party & join state."
          checked={state.config.ipc_tunnel_enabled}
          onChange={(ipc_tunnel_enabled) => applyPatch({ ipc_tunnel_enabled })}
        />
      </PanelSectionRow>
      <PanelSectionRow>
        <ToggleField
          label="Proton Auto-Bridge"
          description={
            state.proton_bridge_available
              ? "Auto-launch pipe bridge into running Proton prefixes."
              : "deck-discord-pipe-bridge.exe not bundled."
          }
          checked={state.config.proton_auto_bridge}
          onChange={(proton_auto_bridge) => applyPatch({ proton_auto_bridge })}
        />
      </PanelSectionRow>
      <PanelSectionRow>
        <SliderField
          label="Poll Interval"
          description={`${(state.config.poll_interval_ms / 1000).toFixed(1)}s`}
          value={state.config.poll_interval_ms / 1000}
          min={1}
          max={5}
          step={0.5}
          showValue
          onChange={(secs) => applyPatch({ poll_interval_ms: Math.round(secs * 1000) })}
        />
      </PanelSectionRow>
      <PanelSectionRow>
        <ButtonItem
          layout="below"
          description={`Cached entries on PC: ${state.pc_detectable_db_count}`}
          onClick={handleRefreshDb}
        >
          Refresh PC Discord DB
        </ButtonItem>
      </PanelSectionRow>
    </PanelSection>
  );
};
