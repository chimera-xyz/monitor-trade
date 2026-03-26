const state = {
  code: null,
  stream: null,
  receiverPeerConnection: null,
  senderPeerConnections: new Map(),
  senderPendingCandidates: new Map(),
  eventSource: null,
  viewerIds: new Set(),
  viewerCount: 0,
  senderConnected: false,
  remoteStreamActive: false,
  viewerId: null,
  pendingCandidates: [],
  snapshotUploadTimer: null,
  framePollTimer: null,
  fallbackActivationTimer: null,
  snapshotInFlight: false,
  snapshotCanvas: null,
  snapshotObjectUrl: null,
  fallbackViewerIds: new Set(),
  fallbackActive: false,
  frameSequence: 0,
};

const LIVE_CAPTURE_MAX_WIDTH = 1920;
const LIVE_CAPTURE_MAX_HEIGHT = 1080;
const LIVE_CAPTURE_FPS = 24;
const SNAPSHOT_INTERVAL_MS = 120;
const FALLBACK_ACTIVATION_DELAY_MS = 1200;
const SNAPSHOT_MAX_EDGE = 1280;
const SNAPSHOT_QUALITY = 0.72;

function byId(id) {
  return document.getElementById(id);
}

function setText(id, value) {
  const element = byId(id);
  if (element) {
    element.textContent = value;
  }
}

function setStatus(id, message, tone = "neutral") {
  const element = byId(id);
  if (!element) {
    return;
  }

  element.textContent = message;
  element.dataset.tone = tone;
}

async function request(path, options = {}) {
  const response = await fetch(path, {
    headers: {
      "Content-Type": "application/json",
      ...(options.headers || {}),
    },
    ...options,
  });

  const contentType = response.headers.get("content-type") || "";
  const payload = contentType.includes("application/json") ? await response.json() : null;

  if (!response.ok) {
    throw new Error(payload?.error || `Request failed with status ${response.status}`);
  }

  return payload;
}

function formatUrls(urls) {
  if (!Array.isArray(urls) || urls.length === 0) {
    return "Belum ada IP LAN. Pastikan laptop dan TV satu jaringan.";
  }

  return urls.join("\n");
}

function ensureViewerId() {
  if (state.viewerId) {
    return state.viewerId;
  }

  const generatedId =
    typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
      ? crypto.randomUUID().replace(/-/g, "").slice(0, 20)
      : `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 10)}`;

  state.viewerId = `viewer-${generatedId}`;
  return state.viewerId;
}

function getConnectedViewerIds() {
  return [...state.viewerIds];
}

function hasFallbackDemand() {
  return state.fallbackViewerIds.size > 0;
}

function countActiveSenderPeers() {
  let count = 0;

  for (const peerConnection of state.senderPeerConnections.values()) {
    if (peerConnection.connectionState === "connected") {
      count += 1;
    }
  }

  return count;
}

async function sendSignal(from, type, data = null, viewerId = null) {
  if (!state.code) {
    return;
  }

  const resolvedViewerId = viewerId || (from === "viewer" ? ensureViewerId() : null);
  const body = { from, type, data };

  if (resolvedViewerId) {
    body.viewerId = resolvedViewerId;
  }

  await request(`/api/sessions/${state.code}/messages`, {
    method: "POST",
    body: JSON.stringify(body),
  });
}

function cleanupReceiverPeerConnection() {
  if (!state.receiverPeerConnection) {
    return;
  }

  state.receiverPeerConnection.ontrack = null;
  state.receiverPeerConnection.onicecandidate = null;
  state.receiverPeerConnection.onconnectionstatechange = null;
  state.receiverPeerConnection.close();
  state.receiverPeerConnection = null;
  state.pendingCandidates = [];
}

function cleanupSenderPeerConnection(viewerId) {
  const peerConnection = state.senderPeerConnections.get(viewerId);

  state.senderPendingCandidates.delete(viewerId);

  if (!peerConnection) {
    return;
  }

  peerConnection.ontrack = null;
  peerConnection.onicecandidate = null;
  peerConnection.onconnectionstatechange = null;
  peerConnection.close();
  state.senderPeerConnections.delete(viewerId);
}

function cleanupAllSenderPeerConnections() {
  for (const viewerId of [...state.senderPeerConnections.keys()]) {
    cleanupSenderPeerConnection(viewerId);
  }
}

function stopCurrentStream() {
  if (!state.stream) {
    return;
  }

  for (const track of state.stream.getTracks()) {
    track.stop();
  }

  state.stream = null;
}

function revokeSnapshotObjectUrl() {
  if (!state.snapshotObjectUrl) {
    return;
  }

  URL.revokeObjectURL(state.snapshotObjectUrl);
  state.snapshotObjectUrl = null;
}

function clearFallbackFrame() {
  const fallbackImage = byId("fallback-frame");

  revokeSnapshotObjectUrl();
  state.frameSequence = 0;

  if (!fallbackImage) {
    return;
  }

  fallbackImage.hidden = true;
  fallbackImage.removeAttribute("src");
}

function stopSnapshotUploadLoop() {
  if (state.snapshotUploadTimer) {
    clearTimeout(state.snapshotUploadTimer);
    state.snapshotUploadTimer = null;
  }

  state.snapshotInFlight = false;
}

function stopFramePolling() {
  if (state.framePollTimer) {
    clearTimeout(state.framePollTimer);
    state.framePollTimer = null;
  }
}

function clearFallbackActivationTimer() {
  if (state.fallbackActivationTimer) {
    clearTimeout(state.fallbackActivationTimer);
    state.fallbackActivationTimer = null;
  }
}

async function clearUploadedFrame() {
  if (!state.code) {
    return;
  }

  try {
    await fetch(`/api/sessions/${state.code}/frame`, {
      method: "DELETE",
      cache: "no-store",
    });
  } catch (error) {
    console.warn("Unable to clear uploaded frame", error);
  }
}

function ensureSnapshotCanvas(width, height) {
  if (!state.snapshotCanvas) {
    state.snapshotCanvas = document.createElement("canvas");
  }

  if (state.snapshotCanvas.width !== width || state.snapshotCanvas.height !== height) {
    state.snapshotCanvas.width = width;
    state.snapshotCanvas.height = height;
  }

  return state.snapshotCanvas;
}

async function uploadSnapshotFrame(sourceVideo) {
  if (
    state.snapshotInFlight ||
    !state.code ||
    !hasFallbackDemand() ||
    !state.stream ||
    !sourceVideo ||
    !sourceVideo.videoWidth ||
    !sourceVideo.videoHeight
  ) {
    return;
  }

  state.snapshotInFlight = true;

  try {
    const sourceWidth = sourceVideo.videoWidth;
    const sourceHeight = sourceVideo.videoHeight;
    const scale = Math.min(1, SNAPSHOT_MAX_EDGE / Math.max(sourceWidth, sourceHeight));
    const canvasWidth = Math.max(1, Math.round(sourceWidth * scale));
    const canvasHeight = Math.max(1, Math.round(sourceHeight * scale));
    const canvas = ensureSnapshotCanvas(canvasWidth, canvasHeight);
    const context = canvas.getContext("2d", { alpha: false });

    if (!context) {
      return;
    }

    context.drawImage(sourceVideo, 0, 0, canvasWidth, canvasHeight);

    const blob = await new Promise((resolve) => {
      canvas.toBlob(resolve, "image/jpeg", SNAPSHOT_QUALITY);
    });

    if (!blob) {
      return;
    }

    await fetch(`/api/sessions/${state.code}/frame`, {
      method: "POST",
      headers: {
        "Content-Type": "image/jpeg",
      },
      cache: "no-store",
      body: blob,
    });
  } catch (error) {
    console.warn("Snapshot upload failed", error);
  } finally {
    state.snapshotInFlight = false;
  }
}

function startSnapshotUploadLoop(sourceVideo) {
  stopSnapshotUploadLoop();

  const tick = async () => {
    if (!state.stream || !hasFallbackDemand()) {
      state.snapshotUploadTimer = null;
      return;
    }

    await uploadSnapshotFrame(sourceVideo);
    if (!state.stream || !hasFallbackDemand()) {
      state.snapshotUploadTimer = null;
      return;
    }

    state.snapshotUploadTimer = setTimeout(tick, SNAPSHOT_INTERVAL_MS);
  };

  tick().catch((error) => {
    console.warn("Snapshot loop stopped unexpectedly", error);
  });
}

function showSenderPreview(active) {
  const stage = byId("sender-stage");
  const placeholder = byId("sender-placeholder");

  if (!stage || !placeholder) {
    return;
  }

  stage.dataset.active = String(active);
  placeholder.hidden = active;
}

async function improveCapturedVideoTrack(track) {
  if (!track) {
    return;
  }

  try {
    track.contentHint = "text";
  } catch {
    // Ignore unsupported browsers.
  }

  if (typeof track.applyConstraints !== "function") {
    return;
  }

  try {
    await track.applyConstraints({
      width: { ideal: LIVE_CAPTURE_MAX_WIDTH, max: LIVE_CAPTURE_MAX_WIDTH },
      height: { ideal: LIVE_CAPTURE_MAX_HEIGHT, max: LIVE_CAPTURE_MAX_HEIGHT },
      frameRate: { ideal: LIVE_CAPTURE_FPS, max: LIVE_CAPTURE_FPS },
    });
  } catch (error) {
    console.warn("Unable to apply enhanced display constraints", error);
  }
}

async function tuneVideoSender(rtpSender) {
  if (!rtpSender?.getParameters || !rtpSender?.setParameters) {
    return;
  }

  try {
    const parameters = rtpSender.getParameters();
    const baseEncoding = parameters.encodings?.[0] || {};

    parameters.degradationPreference = "maintain-framerate";
    parameters.encodings = [
      {
        ...baseEncoding,
        maxBitrate: Math.max(baseEncoding.maxBitrate || 0, 6_000_000),
        maxFramerate: LIVE_CAPTURE_FPS,
        priority: "high",
        networkPriority: "high",
        scaleResolutionDownBy: 1,
      },
    ];

    await rtpSender.setParameters(parameters);
  } catch (error) {
    console.warn("Unable to tune sender parameters", error);
  }
}

async function requestPageFullscreen() {
  if (!document.fullscreenEnabled || document.fullscreenElement) {
    return;
  }

  const target = document.documentElement;
  if (typeof target.requestFullscreen !== "function") {
    return;
  }

  try {
    await target.requestFullscreen({ navigationUI: "hide" });
  } catch {
    await target.requestFullscreen();
  }
}

function getDirectDisplayCode() {
  const pathMatch = window.location.pathname.match(/^\/display\/([A-Z0-9]+)$/i);
  const queryCode = new URLSearchParams(window.location.search).get("code");
  return (pathMatch?.[1] || queryCode || "").trim().toUpperCase();
}

function setDisplayLive(active) {
  if (document.body.dataset.page !== "display") {
    return;
  }

  document.body.dataset.live = String(active);
}

function setFallbackFrame(url, sequence) {
  const fallbackImage = byId("fallback-frame");
  if (!fallbackImage) {
    return;
  }

  revokeSnapshotObjectUrl();
  state.snapshotObjectUrl = url;
  state.frameSequence = sequence;
  fallbackImage.src = url;
  fallbackImage.hidden = false;
}

async function loadLatestFrame(code) {
  const metadata = await request(`/api/sessions/${code}/frame/meta`, {
    cache: "no-store",
  });

  if (!metadata.available) {
    clearFallbackFrame();
    return false;
  }

  if (metadata.sequence === state.frameSequence) {
    return true;
  }

  const response = await fetch(`/api/sessions/${code}/frame?sequence=${metadata.sequence}`, {
    cache: "no-store",
  });

  if (!response.ok) {
    throw new Error(`Frame fetch failed with status ${response.status}`);
  }

  const blob = await response.blob();
  const objectUrl = URL.createObjectURL(blob);
  setFallbackFrame(objectUrl, metadata.sequence);
  return true;
}

function wireSenderPage() {
  const createSessionButton = byId("create-session-button");
  const shareButton = byId("share-button");
  const stopButton = byId("stop-button");
  const copyButton = byId("copy-direct-url-button");
  const preview = byId("sender-preview");

  function syncConnectedViewers(viewers = []) {
    const nextViewerIds = new Set(viewers);

    for (const viewerId of [...state.senderPeerConnections.keys()]) {
      if (!nextViewerIds.has(viewerId)) {
        cleanupSenderPeerConnection(viewerId);
      }
    }

    for (const viewerId of [...state.senderPendingCandidates.keys()]) {
      if (!nextViewerIds.has(viewerId)) {
        state.senderPendingCandidates.delete(viewerId);
      }
    }

    for (const viewerId of [...state.fallbackViewerIds]) {
      if (!nextViewerIds.has(viewerId)) {
        state.fallbackViewerIds.delete(viewerId);
      }
    }

    state.viewerIds = nextViewerIds;
    state.viewerCount = nextViewerIds.size;

    if (!hasFallbackDemand()) {
      stopSnapshotUploadLoop();
      clearUploadedFrame().catch((error) => {
        console.warn("Unable to clear uploaded frame after viewer sync", error);
      });
    }
  }

  async function flushPendingSenderCandidates(viewerId, peerConnection) {
    const pendingCandidates = state.senderPendingCandidates.get(viewerId) || [];

    while (pendingCandidates.length > 0) {
      const candidate = pendingCandidates.shift();
      await peerConnection.addIceCandidate(candidate);
    }

    state.senderPendingCandidates.delete(viewerId);
  }

  async function startBroadcastToViewer(viewerId, reason) {
    if (!state.stream || !state.code || !state.viewerIds.has(viewerId)) {
      return;
    }

    cleanupSenderPeerConnection(viewerId);

    const peerConnection = new RTCPeerConnection({
      iceServers: [],
      bundlePolicy: "max-bundle",
    });
    state.senderPeerConnections.set(viewerId, peerConnection);

    for (const track of state.stream.getTracks()) {
      const sender = peerConnection.addTrack(track, state.stream);
      if (track.kind === "video") {
        tuneVideoSender(sender);
      }
    }

    peerConnection.onicecandidate = ({ candidate }) => {
      if (candidate) {
        sendSignal("sender", "candidate", candidate, viewerId).catch((error) => {
          console.error(`Failed to send sender candidate to ${viewerId}`, error);
        });
      }
    };

    peerConnection.onconnectionstatechange = () => {
      if (state.senderPeerConnections.get(viewerId) !== peerConnection) {
        return;
      }

      if (
        peerConnection.connectionState === "failed" &&
        state.viewerIds.has(viewerId) &&
        !state.fallbackViewerIds.has(viewerId)
      ) {
        startBroadcastToViewer(viewerId, "retry-after-failed").catch((error) => {
          console.error(`Failed to retry broadcast for ${viewerId}`, error);
        });
        return;
      }

      updateSenderStatus();
    };

    try {
      const offer = await peerConnection.createOffer({
        offerToReceiveVideo: false,
        offerToReceiveAudio: false,
      });

      if (state.senderPeerConnections.get(viewerId) !== peerConnection) {
        return;
      }

      await peerConnection.setLocalDescription(offer);

      if (state.senderPeerConnections.get(viewerId) !== peerConnection) {
        return;
      }

      await sendSignal("sender", "offer", peerConnection.localDescription, viewerId);
      setStatus(
        "sender-status",
        `Kode: ${state.code}. Menyiapkan stream ke ${state.viewerCount} viewer (${reason}).`,
        "warning",
      );
    } catch (error) {
      if (state.senderPeerConnections.get(viewerId) === peerConnection) {
        cleanupSenderPeerConnection(viewerId);
      }

      console.error(`Failed to start broadcast for viewer ${viewerId}`, error);
      updateSenderStatus();
    }
  }

  async function startBroadcastToConnectedViewers(reason) {
    const viewerIds = getConnectedViewerIds();

    if (viewerIds.length === 0) {
      updateSenderStatus();
      return;
    }

    await Promise.allSettled(
      viewerIds.map((viewerId) => startBroadcastToViewer(viewerId, reason)),
    );

    updateSenderStatus();
  }

  async function connectEventSource() {
    if (state.eventSource) {
      state.eventSource.close();
    }

    state.eventSource = new EventSource(`/api/sessions/${state.code}/events?role=sender`);

    state.eventSource.addEventListener("session-state", (event) => {
      const payload = JSON.parse(event.data);
      state.senderConnected = payload.senderConnected;
      syncConnectedViewers(payload.viewers || []);

      if (state.stream && state.viewerCount > 0) {
        startBroadcastToConnectedViewers("sender-sync").catch((error) => {
          console.error("Failed to sync sender viewers", error);
        });
      }

      updateSenderStatus();
    });

    state.eventSource.addEventListener("peer-status", (event) => {
      const payload = JSON.parse(event.data);
      if (payload.role !== "viewer" || !payload.viewerId) {
        return;
      }

      if (payload.connected) {
        state.viewerIds.add(payload.viewerId);
        state.viewerCount = payload.viewerCount ?? state.viewerIds.size;

        if (state.stream) {
          startBroadcastToViewer(payload.viewerId, "viewer-connected").catch((error) => {
            console.error(`Failed to connect viewer ${payload.viewerId}`, error);
          });
        }
      } else {
        cleanupSenderPeerConnection(payload.viewerId);
        state.viewerIds.delete(payload.viewerId);
        state.viewerCount = payload.viewerCount ?? state.viewerIds.size;
        state.fallbackViewerIds.delete(payload.viewerId);

        if (!hasFallbackDemand()) {
          stopSnapshotUploadLoop();
          clearUploadedFrame().catch((error) => {
            console.warn("Unable to clear uploaded frame after viewer disconnect", error);
          });
        }

        updateSenderStatus();
      }

      updateSenderStatus();
    });

    state.eventSource.addEventListener("signal", async (event) => {
      const payload = JSON.parse(event.data);
      const viewerId = payload.viewerId;

      try {
        if (payload.type === "answer" && viewerId) {
          const peerConnection = state.senderPeerConnections.get(viewerId);
          if (peerConnection) {
            await peerConnection.setRemoteDescription(payload.data);
            await flushPendingSenderCandidates(viewerId, peerConnection);
          }
        }

        if (payload.type === "candidate" && viewerId) {
          const peerConnection = state.senderPeerConnections.get(viewerId);
          if (peerConnection?.remoteDescription) {
            await peerConnection.addIceCandidate(payload.data);
          } else if (peerConnection) {
            const pendingCandidates = state.senderPendingCandidates.get(viewerId) || [];
            pendingCandidates.push(payload.data);
            state.senderPendingCandidates.set(viewerId, pendingCandidates);
          }
        }

        if (payload.type === "fallback-on" && viewerId) {
          state.fallbackViewerIds.add(viewerId);

          if (state.stream && hasFallbackDemand()) {
            startSnapshotUploadLoop(preview);
          }

          updateSenderStatus();
        }

        if (payload.type === "fallback-off" && viewerId) {
          state.fallbackViewerIds.delete(viewerId);

          if (!hasFallbackDemand()) {
            stopSnapshotUploadLoop();
            await clearUploadedFrame();
          }

          updateSenderStatus();
        }

        if (payload.type === "hangup" && viewerId) {
          cleanupSenderPeerConnection(payload.viewerId);
          state.fallbackViewerIds.delete(payload.viewerId);
          updateSenderStatus();
        }
      } catch (error) {
        console.error("Failed to handle sender signal", error);
      }
    });

    state.eventSource.onerror = () => {
      setStatus(
        "sender-status",
        "Koneksi signaling putus. Browser akan coba nyambung lagi otomatis.",
        "warning",
      );
    };
  }

  function updateSenderStatus() {
    const codeLabel = state.code ? `Kode: ${state.code}. ` : "";
    const viewerCount = state.viewerCount;
    const liveCount = countActiveSenderPeers();
    const fallbackCount = state.fallbackViewerIds.size;
    const fallbackLabel =
      fallbackCount > 0 ? ` ${fallbackCount} viewer pakai mode kompatibel.` : "";

    if (!state.code) {
      setStatus("sender-status", "Bikin sesi dulu dari laptop ini.", "neutral");
      return;
    }

    if (!state.stream && viewerCount === 0) {
      setStatus(
        "sender-status",
        `${codeLabel}Belum share layar dan belum ada viewer yang connect.`,
        "neutral",
      );
      return;
    }

    if (!state.stream && viewerCount > 0) {
      setStatus(
        "sender-status",
        `${codeLabel}${viewerCount} viewer sudah connect. Tinggal klik Start Screen Share.`,
        "good",
      );
      return;
    }

    if (state.stream && viewerCount === 0) {
      setStatus(
        "sender-status",
        `${codeLabel}Layar sudah ditangkap. Belum ada viewer connect ke sesi ini.`,
        "warning",
      );
      return;
    }

    if (liveCount > 0) {
      setStatus(
        "sender-status",
        `${codeLabel}Streaming aktif ke ${liveCount}/${viewerCount} viewer.${fallbackLabel}`,
        "good",
      );
      return;
    }

    setStatus(
      "sender-status",
      `${codeLabel}${viewerCount} viewer terhubung, lagi nego koneksi streaming.${fallbackLabel}`,
      "warning",
    );
  }

  async function createSession() {
    cleanupAllSenderPeerConnections();
    state.senderPendingCandidates.clear();
    state.viewerIds = new Set();
    state.viewerCount = 0;
    state.fallbackViewerIds = new Set();
    state.remoteStreamActive = false;
    state.fallbackActive = false;
    clearFallbackActivationTimer();
    stopFramePolling();
    stopSnapshotUploadLoop();

    const payload = await request("/api/sessions", { method: "POST" });
    state.code = payload.code;

    setText("session-code", payload.code);
    setText("sender-url", payload.senderUrl);
    setText("viewer-base-urls", formatUrls(payload.viewerBaseUrls));
    setText("viewer-direct-urls", formatUrls(payload.directViewerUrls));

    await connectEventSource();
    updateSenderStatus();
  }

  async function chooseScreen() {
    if (!state.code) {
      await createSession();
    }

    try {
      const stream = await navigator.mediaDevices.getDisplayMedia({
        audio: false,
        video: {
          frameRate: { ideal: LIVE_CAPTURE_FPS, max: LIVE_CAPTURE_FPS },
          width: { ideal: LIVE_CAPTURE_MAX_WIDTH, max: LIVE_CAPTURE_MAX_WIDTH },
          height: { ideal: LIVE_CAPTURE_MAX_HEIGHT, max: LIVE_CAPTURE_MAX_HEIGHT },
        },
      });

      stopCurrentStream();
      cleanupAllSenderPeerConnections();
      state.senderPendingCandidates.clear();
      stopSnapshotUploadLoop();
      state.stream = stream;
      preview.srcObject = stream;
      showSenderPreview(true);
      preview.play().catch(() => {});

      const [videoTrack] = stream.getVideoTracks();
      if (videoTrack) {
        improveCapturedVideoTrack(videoTrack);
        videoTrack.addEventListener("ended", async () => {
          const viewerIds = getConnectedViewerIds();

          cleanupAllSenderPeerConnections();
          state.senderPendingCandidates.clear();
          stopSnapshotUploadLoop();
          state.fallbackViewerIds.clear();
          stopCurrentStream();
          preview.srcObject = null;
          showSenderPreview(false);
          updateSenderStatus();
          await clearUploadedFrame();
          await Promise.allSettled(
            viewerIds.map((viewerId) => sendSignal("sender", "hangup", null, viewerId)),
          );
        });
      }

      if (hasFallbackDemand()) {
        startSnapshotUploadLoop(preview);
      }

      if (state.viewerCount > 0) {
        await startBroadcastToConnectedViewers("share-started");
      } else {
        updateSenderStatus();
      }
    } catch (error) {
      console.error("Screen capture failed", error);
      setStatus("sender-status", `Screen share batal atau gagal: ${error.message}`, "danger");
    }
  }

  async function stopBroadcast() {
    const viewerIds = getConnectedViewerIds();

    cleanupAllSenderPeerConnections();
    state.senderPendingCandidates.clear();
    stopSnapshotUploadLoop();
    state.fallbackViewerIds.clear();
    stopCurrentStream();
    preview.srcObject = null;
    showSenderPreview(false);
    await clearUploadedFrame();
    await Promise.allSettled(
      viewerIds.map((viewerId) => sendSignal("sender", "hangup", null, viewerId)),
    );
    updateSenderStatus();
  }

  createSessionButton.addEventListener("click", () => {
    createSession().catch((error) => {
      console.error("Failed to create session", error);
      setStatus("sender-status", `Gagal bikin sesi: ${error.message}`, "danger");
    });
  });

  shareButton.addEventListener("click", () => {
    chooseScreen();
  });

  stopButton.addEventListener("click", () => {
    stopBroadcast().catch((error) => {
      console.error("Failed to stop broadcast", error);
      setStatus("sender-status", `Gagal stop broadcast: ${error.message}`, "danger");
    });
  });

  copyButton.addEventListener("click", async () => {
    const viewerUrls = byId("viewer-direct-urls")?.textContent || "";
    if (!viewerUrls.trim()) {
      return;
    }

    try {
      await navigator.clipboard.writeText(viewerUrls);
      setStatus("sender-status", "URL display TV berhasil disalin.", "good");
    } catch (error) {
      console.error("Clipboard error", error);
      setStatus("sender-status", "Clipboard gagal. Copy manual dari layar.", "warning");
    }
  });

  createSession().catch((error) => {
    console.error("Failed to initialize sender page", error);
    setStatus("sender-status", `Gagal load sender: ${error.message}`, "danger");
  });
  showSenderPreview(false);
}

function wireReceiverPage({ displayMode }) {
  const connectButton = byId("connect-button");
  const codeInput = byId("viewer-code-input");
  const fullscreenButton = byId("fullscreen-button");
  const startButton = byId("display-start-button");
  const remoteVideo = byId("remote-video");
  const realtimeSupported = typeof window.RTCPeerConnection === "function";

  if (remoteVideo) {
    remoteVideo.muted = true;
    remoteVideo.defaultMuted = true;
  }

  function updateViewerStatus(message, tone = "neutral") {
    setStatus("viewer-status", message, tone);
  }

  function showViewerStage(active) {
    const stage = byId("viewer-stage");
    const placeholder = byId("viewer-placeholder");

    if (stage) {
      stage.dataset.active = String(active);
    }

    if (placeholder) {
      placeholder.hidden = active;
    }

    setDisplayLive(active);
  }

  async function ensureRemotePlayback() {
    if (!remoteVideo?.srcObject) {
      return false;
    }

    try {
      await remoteVideo.play();
      return true;
    } catch (error) {
      console.warn("Remote video playback did not start automatically", error);
      updateViewerStatus(
        displayMode
          ? "Video sudah masuk, tapi autoplay diblok browser. Tekan Start sekali."
          : "Video sudah masuk, tapi autoplay diblok browser. Klik area video sekali.",
        "warning",
      );
      return false;
    }
  }

  function scheduleFramePolling() {
    if (!displayMode || !state.code) {
      return;
    }

    stopFramePolling();

    const tick = async () => {
      try {
        const hasFrame = await loadLatestFrame(state.code);
        if (hasFrame) {
          showViewerStage(true);
          updateViewerStatus("Live.", "good");
        } else if (!remoteVideo?.srcObject) {
          showViewerStage(false);
        }
      } catch (error) {
        console.warn("Frame polling failed", error);
      }

      state.framePollTimer = setTimeout(tick, SNAPSHOT_INTERVAL_MS);
    };

    tick().catch((error) => {
      console.warn("Display frame poller stopped unexpectedly", error);
    });
  }

  async function setFallbackActive(active) {
    if (!displayMode) {
      return;
    }

    clearFallbackActivationTimer();

    if (active) {
      scheduleFramePolling();
    } else {
      stopFramePolling();
      clearFallbackFrame();
    }

    if (state.fallbackActive === active) {
      return;
    }

    state.fallbackActive = active;

    if (!state.code) {
      return;
    }

    try {
      await sendSignal("viewer", active ? "fallback-on" : "fallback-off");
    } catch (error) {
      console.warn(`Failed to toggle fallback mode to ${active}`, error);
    }
  }

  function scheduleFallbackActivation(message) {
    if (
      !displayMode ||
      !state.code ||
      !state.senderConnected ||
      !realtimeSupported ||
      state.remoteStreamActive ||
      state.fallbackActive
    ) {
      return;
    }

    clearFallbackActivationTimer();
    state.fallbackActivationTimer = setTimeout(() => {
      setFallbackActive(true).catch((error) => {
        console.warn("Failed to enable fallback mode", error);
      });
      updateViewerStatus(message, "warning");
    }, FALLBACK_ACTIVATION_DELAY_MS);
  }

  async function connectEventSource() {
    if (state.eventSource) {
      state.eventSource.close();
    }

    const viewerId = ensureViewerId();
    state.eventSource = new EventSource(
      `/api/sessions/${state.code}/events?role=viewer&viewerId=${encodeURIComponent(viewerId)}`,
    );

    state.eventSource.addEventListener("session-state", (event) => {
      const payload = JSON.parse(event.data);
      state.senderConnected = payload.senderConnected;

      if (!state.senderConnected) {
        clearFallbackActivationTimer();
        updateViewerStatus(
          displayMode
            ? "Terhubung ke sesi. Menunggu stream dari laptop."
            : "Viewer tersambung. Menunggu broadcaster dari laptop.",
          "warning",
        );
      } else if (displayMode) {
        scheduleFallbackActivation("Stream realtime belum masuk. Beralih ke mode kompatibel.");
      }
    });

    state.eventSource.addEventListener("peer-status", (event) => {
      const payload = JSON.parse(event.data);
      if (payload.role !== "sender") {
        return;
      }

      state.senderConnected = payload.connected;
      if (!state.senderConnected) {
        cleanupReceiverPeerConnection();
        state.remoteStreamActive = false;
        remoteVideo.srcObject = null;
        setFallbackActive(false).catch((error) => {
          console.warn("Failed to disable fallback mode", error);
        });
        showViewerStage(false);
        updateViewerStatus(
          displayMode
            ? "Koneksi ke broadcaster putus. Menunggu reconnect."
            : "Broadcaster putus. Menunggu reconnect dari laptop.",
          "warning",
        );
      } else {
        scheduleFallbackActivation("Broadcaster terdeteksi, tapi video realtime belum masuk.");
        updateViewerStatus(
          displayMode
            ? "Broadcaster terdeteksi. Menunggu video masuk."
            : "Broadcaster terdeteksi. Menunggu stream masuk.",
          "warning",
        );
      }
    });

    state.eventSource.addEventListener("signal", async (event) => {
      const payload = JSON.parse(event.data);

      try {
        if (payload.type === "offer") {
          if (!realtimeSupported) {
            await setFallbackActive(true);
            updateViewerStatus(
              "Browser display ini tidak kuat menerima stream realtime. Pakai mode kompatibel.",
              "warning",
            );
            return;
          }

          scheduleFallbackActivation("Stream realtime lambat masuk. Pakai mode kompatibel dulu.");
          await acceptOffer(payload.data);
        }

        if (payload.type === "candidate") {
          if (state.receiverPeerConnection?.remoteDescription) {
            await state.receiverPeerConnection.addIceCandidate(payload.data);
          } else {
            state.pendingCandidates.push(payload.data);
          }
        }

        if (payload.type === "hangup") {
          cleanupReceiverPeerConnection();
          state.remoteStreamActive = false;
          remoteVideo.srcObject = null;
          await setFallbackActive(false);
          showViewerStage(false);
          updateViewerStatus(
            displayMode
              ? "Screen share dihentikan dari laptop."
              : "Screen share dihentikan dari laptop.",
            "warning",
          );
        }
      } catch (error) {
        console.error("Failed to handle viewer signal", error);
        updateViewerStatus(`Signal error: ${error.message}`, "danger");
      }
    });

    state.eventSource.onerror = () => {
      updateViewerStatus(
        displayMode
          ? "Koneksi display ke server putus. Browser akan reconnect otomatis."
          : "Koneksi viewer ke server putus. Browser akan reconnect otomatis.",
        "warning",
      );
    };
  }

  async function acceptOffer(offer) {
    cleanupReceiverPeerConnection();

    const peerConnection = new RTCPeerConnection({
      iceServers: [],
      bundlePolicy: "max-bundle",
    });
    state.receiverPeerConnection = peerConnection;

    peerConnection.onicecandidate = ({ candidate }) => {
      if (candidate) {
        sendSignal("viewer", "candidate", candidate).catch((error) => {
          console.error("Failed to send viewer candidate", error);
        });
      }
    };

    peerConnection.ontrack = (event) => {
      try {
        if (event.receiver && "playoutDelayHint" in event.receiver) {
          event.receiver.playoutDelayHint = 0;
        }
      } catch {
        // Ignore unsupported receivers.
      }

      const [stream] = event.streams;
      state.remoteStreamActive = true;
      remoteVideo.srcObject = stream;
      showViewerStage(true);
      ensureRemotePlayback().catch(() => {});
      setFallbackActive(false).catch((error) => {
        console.warn("Failed to disable fallback mode after video track arrived", error);
      });
      updateViewerStatus(displayMode ? "Live." : "Stream aktif.", "good");
    };

    peerConnection.onconnectionstatechange = () => {
      if (peerConnection.connectionState === "connected") {
        state.remoteStreamActive = true;
        ensureRemotePlayback().catch(() => {});
        setFallbackActive(false).catch((error) => {
          console.warn("Failed to disable fallback mode after connection", error);
        });
        updateViewerStatus(displayMode ? "Live." : "TV sedang menerima stream.", "good");
      }

      if (peerConnection.connectionState === "disconnected") {
        state.remoteStreamActive = false;
        scheduleFallbackActivation("Stream realtime terputus. Pakai mode kompatibel sementara.");
        updateViewerStatus(
          displayMode
            ? "Stream terputus. Menunggu broadcaster kirim ulang stream."
            : "Stream terputus. Menunggu offer baru...",
          "warning",
        );
      }

      if (peerConnection.connectionState === "failed") {
        state.remoteStreamActive = false;
        setFallbackActive(displayMode).catch((error) => {
          console.warn("Failed to enable fallback mode after stream failure", error);
        });
        updateViewerStatus(
          displayMode
            ? "Koneksi stream gagal. Menunggu retry otomatis."
            : "Koneksi stream gagal. Menunggu retry otomatis...",
          "danger",
        );
      }
    };

    await peerConnection.setRemoteDescription(offer);

    while (state.pendingCandidates.length > 0) {
      const candidate = state.pendingCandidates.shift();
      await peerConnection.addIceCandidate(candidate);
    }

    const answer = await peerConnection.createAnswer();
    await peerConnection.setLocalDescription(answer);
    await sendSignal("viewer", "answer", peerConnection.localDescription);
    scheduleFallbackActivation("Koneksi realtime lambat stabil. Pakai mode kompatibel dulu.");
    updateViewerStatus(
      displayMode
        ? "Koneksi diterima. Menyiapkan video."
        : "Offer diterima. Sedang menyiapkan video...",
      "warning",
    );
  }

  async function connectToCode(code) {
    const normalizedCode = code.trim().toUpperCase();
    if (!normalizedCode) {
      updateViewerStatus(
        displayMode ? "URL display ini belum punya kode sesi." : "Masukkan kode sesi dulu.",
        "danger",
      );
      return;
    }

    const payload = await request(`/api/sessions/${normalizedCode}`);
    state.code = payload.code;
    state.frameSequence = 0;
    state.remoteStreamActive = false;
    state.fallbackActive = false;
    clearFallbackActivationTimer();
    stopFramePolling();
    cleanupReceiverPeerConnection();
    ensureViewerId();

    if (!displayMode) {
      localStorage.setItem("viewer-code", payload.code);
    }

    if (displayMode) {
      clearFallbackFrame();
    }

    if (codeInput) {
      codeInput.value = payload.code;
    }

    await connectEventSource();
    showViewerStage(false);
    if (displayMode && !realtimeSupported) {
      await setFallbackActive(true);
      updateViewerStatus(
        "Browser display ini tidak mendukung WebRTC penuh. Pakai mode kompatibel.",
        "warning",
      );
      return;
    }

    if (displayMode && payload.senderConnected) {
      scheduleFallbackActivation("Display terhubung, tapi stream realtime belum masuk.");
    }
    updateViewerStatus(
      displayMode
        ? "Display terhubung. Menunggu screen share dari laptop."
        : "Viewer tersambung. Menunggu stream dari laptop.",
      "warning",
    );
  }

  if (connectButton && codeInput) {
    connectButton.addEventListener("click", () => {
      connectToCode(codeInput.value).catch((error) => {
        console.error("Failed to connect viewer", error);
        updateViewerStatus(`Gagal connect: ${error.message}`, "danger");
      });
    });
  }

  if (fullscreenButton) {
    fullscreenButton.addEventListener("click", async () => {
      try {
        await ensureRemotePlayback();
        await requestPageFullscreen();
      } catch (error) {
        console.error("Fullscreen failed", error);
        updateViewerStatus(`Fullscreen gagal: ${error.message}`, "danger");
      }
    });
  }

  if (startButton) {
    startButton.addEventListener("click", async () => {
      try {
        await ensureRemotePlayback();
        await requestPageFullscreen();
      } catch (error) {
        console.error("Display start failed", error);
        updateViewerStatus(`Start gagal: ${error.message}`, "danger");
      }
    });
  }

  if (displayMode) {
    const fullscreenKeys = new Set(["Enter", "F", "f"]);
    document.addEventListener("keydown", (event) => {
      if (fullscreenKeys.has(event.key)) {
        ensureRemotePlayback().catch(() => {});
        requestPageFullscreen().catch(() => {});
      }
    });

    document.addEventListener(
      "click",
      () => {
        ensureRemotePlayback().catch(() => {});
        requestPageFullscreen().catch(() => {});
      },
      { once: true },
    );
  }

  const params = new URLSearchParams(window.location.search);
  const paramCode = params.get("code");
  const storedCode = displayMode ? "" : localStorage.getItem("viewer-code");
  const bootCode = displayMode ? getDirectDisplayCode() : paramCode || storedCode || "";

  if (codeInput) {
    codeInput.value = bootCode;
  }

  if (bootCode) {
    connectToCode(bootCode).catch((error) => {
      console.error("Auto connect receiver failed", error);
      updateViewerStatus(`Gagal auto-connect: ${error.message}`, "danger");
    });
  } else if (displayMode) {
    showViewerStage(false);
    updateViewerStatus("URL display ini belum punya kode sesi yang valid.", "danger");
  }
}

function wireViewerPage() {
  wireReceiverPage({ displayMode: false });
}

function wireDisplayPage() {
  wireReceiverPage({ displayMode: true });
}

function wireHomePage() {
  request("/api/network")
    .then((payload) => {
      setText("home-localhost-url", `${payload.localhostOrigin}/sender`);
      setText(
        "home-viewer-urls",
        formatUrls(payload.lanOrigins.map((origin) => `${origin}/viewer`)),
      );
    })
    .catch((error) => {
      console.error("Failed to load network info", error);
      setText("home-viewer-urls", "Tidak bisa baca IP lokal saat ini.");
    });
}

document.addEventListener("DOMContentLoaded", () => {
  const page = document.body.dataset.page;

  if (page === "sender") {
    wireSenderPage();
    return;
  }

  if (page === "viewer") {
    wireViewerPage();
    return;
  }

  if (page === "display") {
    wireDisplayPage();
    return;
  }

  wireHomePage();
});
