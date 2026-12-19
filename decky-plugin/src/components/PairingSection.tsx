import { toaster } from "@decky/api";
import {
  ButtonItem,
  PanelSection,
  PanelSectionRow,
  TextField,
} from "@decky/ui";
import React, { FC, useState } from "react";

import {
  connectManual,
  DeckStateSnapshot,
  DiscoveredPc,
  discoverPcs,
  pairPc,
  unpairPc,
} from "../backend";

interface PairingSectionProps {
  state: DeckStateSnapshot;
  onStateChange: (next: DeckStateSnapshot) => void;
}

export const PairingSection: FC<PairingSectionProps> = ({
  state,
  onStateChange,
}) => {
  const [scanning, setScanning] = useState(false);
  const [pairing, setPairing] = useState(false);
  const [pcs, setPcs] = useState<DiscoveredPc[]>([]);
  const [selectedPcId, setSelectedPcId] = useState<string | null>(null);
  const selectedPc = pcs.find((pc) => pc.pc_id === selectedPcId) ?? null;
  const [pin, setPin] = useState("");
  const [showManual, setShowManual] = useState(false);
  const [manualHost, setManualHost] = useState(state.config.pc_host ?? "");
  const [manualPort, setManualPort] = useState(String(state.config.pc_port || 48721));
  const [manualToken, setManualToken] = useState("");

  const handleScan = async () => {
    setScanning(true);
    try {
      const found = await discoverPcs();
      setPcs(found);
      if (found.length === 1) {
        if (selectedPcId !== found[0].pc_id) {
          setPin("");
        }
        setSelectedPcId(found[0].pc_id);
      } else if (!found.some((pc) => pc.pc_id === selectedPcId)) {
        setSelectedPcId(null);
        setPin("");
      }
      toaster.toast({
        title: "LAN Scan Complete",
        body:
          found.length > 0
            ? found.length === 1
              ? "Found 1 PC."
              : `Found ${found.length} PCs.`
            : "No PC daemons responded on UDP 48720.",
      });
    } catch (err) {
      toaster.toast({ title: "Scan Failed", body: String(err) });
    } finally {
      setScanning(false);
    }
  };

  const handlePair = async () => {
    if (!selectedPc) return;
    setPairing(true);
    try {
      const next = await pairPc(selectedPc.ip, selectedPc.tcp_port, pin);
      onStateChange(next);
      setPcs([]);
      setSelectedPcId(null);
      setPin("");
      toaster.toast({
        title: "Paired",
        body: `Connected to ${next.config.pc_hostname ?? selectedPc.hostname}.`,
      });
    } catch (err) {
      toaster.toast({ title: "Pairing Failed", body: String(err) });
    } finally {
      setPairing(false);
    }
  };

  const handleManualConnect = async () => {
    const trimmedPort = manualPort.trim();
    const portNum = /^\d+$/.test(trimmedPort)
      ? Number.parseInt(trimmedPort, 10)
      : Number.NaN;
    if (!Number.isInteger(portNum) || portNum < 1 || portNum > 65535) {
      toaster.toast({
        title: "Invalid Port",
        body: "Enter a TCP port between 1 and 65535.",
      });
      return;
    }
    setPairing(true);
    try {
      const next = await connectManual(manualHost.trim(), portNum, manualToken.trim());
      onStateChange(next);
      setPcs([]);
      setSelectedPcId(null);
      setPin("");
      setManualToken("");
      setShowManual(false);
      toaster.toast({ title: "Manual Config Saved", body: `Host: ${manualHost}` });
    } catch (err) {
      toaster.toast({ title: "Connection Failed", body: String(err) });
    } finally {
      setPairing(false);
    }
  };

  const handleUnpair = async () => {
    try {
      const next = await unpairPc();
      onStateChange(next);
      toaster.toast({ title: "Unpaired", body: "Cleared saved PC credentials." });
    } catch (err) {
      toaster.toast({ title: "Unpair Failed", body: String(err) });
    }
  };

  return (
    <PanelSection title="PC Discovery & Pairing">
      <PanelSectionRow>
        <ButtonItem layout="below" disabled={scanning} onClick={handleScan}>
          {scanning ? "Scanning LAN…" : "Scan LAN for PCs"}
        </ButtonItem>
      </PanelSectionRow>

      {pcs.map((pc) => (
        <PanelSectionRow key={pc.pc_id}>
          <ButtonItem
            layout="below"
            description={`${pc.ip}:${pc.tcp_port} • ${pc.os}${pc.pairing_open ? " • Pairing Open" : ""}`}
            onClick={() => {
              if (selectedPcId !== pc.pc_id) {
                setPin("");
              }
              setSelectedPcId(pc.pc_id);
            }}
          >
            {selectedPc?.pc_id === pc.pc_id ? `✓ ${pc.hostname}` : pc.hostname}
          </ButtonItem>
        </PanelSectionRow>
      ))}

      {selectedPc && (
        <>
          <PanelSectionRow>
            <TextField
              label={`6-Digit PIN for ${selectedPc.hostname}`}
              description={
                !selectedPc.pairing_open
                  ? "Open a pairing window on the PC first."
                  : undefined
              }
              value={pin}
              onChange={(e) => setPin(e.target.value)}
            />
          </PanelSectionRow>
          <PanelSectionRow>
            <ButtonItem
              layout="below"
              disabled={pairing || pin.replace(/\D/g, "").length !== 6}
              onClick={handlePair}
            >
              {pairing ? "Pairing…" : `Pair with ${selectedPc.hostname}`}
            </ButtonItem>
          </PanelSectionRow>
        </>
      )}

      <PanelSectionRow>
        <ButtonItem layout="below" onClick={() => setShowManual((v) => !v)}>
          {showManual ? "Hide Manual Connection" : "Manual IP & Token Setup"}
        </ButtonItem>
      </PanelSectionRow>

      {showManual && (
        <>
          <PanelSectionRow>
            <TextField
              label="PC IP / Hostname"
              value={manualHost}
              onChange={(e) => setManualHost(e.target.value)}
            />
          </PanelSectionRow>
          <PanelSectionRow>
            <TextField
              label="TCP Port"
              value={manualPort}
              onChange={(e) => setManualPort(e.target.value)}
            />
          </PanelSectionRow>
          <PanelSectionRow>
            <TextField
              label="Auth Token"
              description={
                <>
                  From{" "}
                  <code
                    style={{
                      padding: "1px 4px",
                      borderRadius: "3px",
                      background: "rgba(255, 255, 255, 0.1)",
                    }}
                  >
                    deck-discord-pc config show-token
                  </code>
                </>
              }
              value={manualToken}
              onChange={(e) => setManualToken(e.target.value)}
            />
          </PanelSectionRow>
          <PanelSectionRow>
            <ButtonItem
              layout="below"
              disabled={pairing || !manualHost.trim() || !manualToken.trim()}
              onClick={handleManualConnect}
            >
              Save & Connect
            </ButtonItem>
          </PanelSectionRow>
        </>
      )}

      {state.config.paired && (
        <PanelSectionRow>
          <ButtonItem layout="below" onClick={handleUnpair}>
            Unpair Current PC
          </ButtonItem>
        </PanelSectionRow>
      )}
    </PanelSection>
  );
};
