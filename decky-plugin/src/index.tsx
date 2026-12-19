import { definePlugin, toaster } from "@decky/api";
import { ButtonItem, PanelSection, PanelSectionRow, staticClasses } from "@decky/ui";
import React, { FC, useEffect, useState } from "react";
import { FaDiscord } from "react-icons/fa";

import {
  DeckStateSnapshot,
  getState,
  restartDaemon,
  subscribeStateChanged,
} from "./backend";
import { PairingSection } from "./components/PairingSection";
import { ProtonHelperSection } from "./components/ProtonHelperSection";
import { SettingsSection } from "./components/SettingsSection";
import { StatusSection } from "./components/StatusSection";

const Content: FC = () => {
  const [state, setState] = useState<DeckStateSnapshot | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const unsubscribe = subscribeStateChanged((snapshot) => {
      if (active) {
        setState(snapshot);
        setError(null);
      }
    });

    getState()
      .then((initial) => {
        if (active) {
          setState(initial);
          setError(null);
        }
      })
      .catch((err) => {
        if (active) {
          setError(String(err));
        }
      });

    return () => {
      active = false;
      unsubscribe();
    };
  }, []);

  const handleRestart = async () => {
    try {
      const next = await restartDaemon();
      setState(next);
      setError(null);
      toaster.toast({ title: "Daemon Restarted", body: "Relay backend is running." });
    } catch (err) {
      setError(String(err));
      toaster.toast({ title: "Restart Failed", body: String(err) });
    }
  };

  if (error && !state) {
    return (
      <PanelSection title="Discord Presence Relay">
        <PanelSectionRow>
          <div style={{ color: "#f04747", fontSize: "12px" }}>{error}</div>
        </PanelSectionRow>
        <PanelSectionRow>
          <ButtonItem layout="below" onClick={handleRestart}>
            Retry Backend
          </ButtonItem>
        </PanelSectionRow>
      </PanelSection>
    );
  }

  if (!state) {
    return (
      <PanelSection title="Discord Presence Relay">
        <PanelSectionRow>
          <div>Loading relay status…</div>
        </PanelSectionRow>
      </PanelSection>
    );
  }

  return (
    <>
      <StatusSection state={state} />
      <PairingSection state={state} onStateChange={setState} />
      <SettingsSection state={state} onStateChange={setState} />
      <ProtonHelperSection state={state} />
    </>
  );
};

export default definePlugin(() => ({
  name: "Discord Presence Relay",
  titleView: <div className={staticClasses.Title}>Discord Presence Relay</div>,
  content: <Content />,
  icon: <FaDiscord />,
  onDismount() {
    // Cleanup handled by React effect unsubscribe; Rust daemon continues in background.
  },
}));
