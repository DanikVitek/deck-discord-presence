import { Field, PanelSection, PanelSectionRow } from "@decky/ui";
import React, { FC } from "react";

import { DeckStateSnapshot } from "../backend";

interface ProtonHelperSectionProps {
  state: DeckStateSnapshot;
}

export const ProtonHelperSection: FC<ProtonHelperSectionProps> = ({
  state,
}) => {
  return (
    <PanelSection title="Proton Launch Helper">
      <PanelSectionRow>
        <Field
          label="Optional Launch Option"
          description="Only needed for SDK games that open \\.\pipe\discord-ipc-0 immediately at startup."
          childrenLayout="below"
        >
          <code
            style={{
              display: "block",
              fontSize: "11px",
              wordBreak: "break-all",
              padding: "6px 8px",
              borderRadius: "4px",
              background: "rgba(255, 255, 255, 0.08)",
            }}
          >
            {state.proton_launch_option ||
              "~/.local/share/deck-discord-presence/proton-bridge.sh %command%"}
          </code>
        </Field>
      </PanelSectionRow>
    </PanelSection>
  );
};
