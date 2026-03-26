import { createServer } from "node:http";
import { createReadStream } from "node:fs";
import { access } from "node:fs/promises";
import os from "node:os";
import { dirname, extname, join } from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const publicDir = join(__dirname, "public");
const port = Number(process.env.PORT || 3000);

const SESSION_TTL_MS = 8 * 60 * 60 * 1000;
const HEARTBEAT_MS = 15 * 1000;
const SIGNAL_QUEUE_LIMIT = 100;
const FRAME_MAX_BYTES = 12 * 1024 * 1024;
const CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const VIEWER_ID_PATTERN = /^[A-Za-z0-9_-]{6,64}$/;
const sessions = new Map();

const contentTypes = {
  ".css": "text/css; charset=utf-8",
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".png": "image/png",
  ".svg": "image/svg+xml",
};

function generateCode(length = 6) {
  let code = "";

  while (code.length < length) {
    const index = Math.floor(Math.random() * CODE_ALPHABET.length);
    code += CODE_ALPHABET[index];
  }

  return code;
}

function normalizeViewerId(viewerId) {
  const value = String(viewerId || "").trim();
  return VIEWER_ID_PATTERN.test(value) ? value : null;
}

function getLanAddresses() {
  const interfaces = os.networkInterfaces();
  const addresses = new Set();

  for (const entries of Object.values(interfaces)) {
    for (const entry of entries || []) {
      if (entry.family !== "IPv4" || entry.internal) {
        continue;
      }

      addresses.add(entry.address);
    }
  }

  return [...addresses];
}

function buildOriginList() {
  const lanOrigins = getLanAddresses().map((address) => `http://${address}:${port}`);
  return {
    localhostOrigin: `http://localhost:${port}`,
    lanOrigins,
  };
}

function getConnectedViewerIds(session) {
  const viewerIds = [];

  for (const [viewerId, viewer] of session.viewers.entries()) {
    if (viewer.connected && viewer.stream && !viewer.stream.writableEnded) {
      viewerIds.push(viewerId);
    }
  }

  return viewerIds;
}

function getConnectedViewerCount(session) {
  return getConnectedViewerIds(session).length;
}

function buildSessionPayload(session) {
  const { localhostOrigin, lanOrigins } = buildOriginList();
  const directDisplayPath = `/display/${session.code}`;
  const viewers = getConnectedViewerIds(session);

  return {
    code: session.code,
    createdAt: session.createdAt,
    localhostOrigin,
    lanOrigins,
    viewerBaseUrls: lanOrigins.map((origin) => `${origin}/viewer`),
    directViewerUrls: lanOrigins.map((origin) => `${origin}${directDisplayPath}`),
    senderUrl: `${localhostOrigin}/sender`,
    viewerPath: "/viewer",
    directViewerPath: directDisplayPath,
    senderConnected: session.senderConnected,
    viewerConnected: viewers.length > 0,
    viewerCount: viewers.length,
    viewers,
  };
}

function createSession() {
  let code = generateCode();

  while (sessions.has(code)) {
    code = generateCode();
  }

  const session = {
    code,
    createdAt: Date.now(),
    updatedAt: Date.now(),
    senderConnected: false,
    senderStream: null,
    pendingForSender: [],
    viewers: new Map(),
    latestFrame: null,
  };

  sessions.set(code, session);
  return session;
}

function getSession(code) {
  const session = sessions.get((code || "").toUpperCase());
  if (!session) {
    return null;
  }

  session.updatedAt = Date.now();
  return session;
}

function getOrCreateViewer(session, viewerId) {
  let viewer = session.viewers.get(viewerId);

  if (!viewer) {
    viewer = {
      id: viewerId,
      connected: false,
      stream: null,
      pending: [],
      updatedAt: Date.now(),
    };
    session.viewers.set(viewerId, viewer);
  }

  return viewer;
}

function cleanupExpiredSessions() {
  const now = Date.now();

  for (const [code, session] of sessions.entries()) {
    const idleFor = now - session.updatedAt;
    if (idleFor < SESSION_TTL_MS) {
      continue;
    }

    closeClient(session.senderStream);

    for (const viewer of session.viewers.values()) {
      closeClient(viewer.stream);
    }

    sessions.delete(code);
  }
}

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
  });
  res.end(JSON.stringify(payload));
}

function sendEvent(client, event, payload) {
  if (!client || client.writableEnded) {
    return false;
  }

  client.write(`event: ${event}\n`);
  client.write(`data: ${JSON.stringify(payload)}\n\n`);
  return true;
}

function closeClient(client) {
  if (!client || client.writableEnded) {
    return;
  }

  client.end();
}

function queueOrSendToSender(session, message) {
  if (!sendEvent(session.senderStream, "signal", message)) {
    session.pendingForSender.push(message);

    if (session.pendingForSender.length > SIGNAL_QUEUE_LIMIT) {
      session.pendingForSender.splice(0, session.pendingForSender.length - SIGNAL_QUEUE_LIMIT);
    }
  }
}

function queueOrSendToViewer(session, viewerId, message) {
  const viewer = session.viewers.get(viewerId);
  if (!viewer) {
    return false;
  }

  if (!sendEvent(viewer.stream, "signal", message)) {
    viewer.pending.push(message);

    if (viewer.pending.length > SIGNAL_QUEUE_LIMIT) {
      viewer.pending.splice(0, viewer.pending.length - SIGNAL_QUEUE_LIMIT);
    }
  }

  return true;
}

function flushSenderQueue(session) {
  while (
    session.pendingForSender.length > 0 &&
    session.senderStream &&
    !session.senderStream.writableEnded
  ) {
    const message = session.pendingForSender.shift();
    sendEvent(session.senderStream, "signal", message);
  }
}

function flushViewerQueue(viewer) {
  while (viewer.pending.length > 0 && viewer.stream && !viewer.stream.writableEnded) {
    const message = viewer.pending.shift();
    sendEvent(viewer.stream, "signal", message);
  }
}

function notifySenderAboutViewer(session, viewerId, connected) {
  sendEvent(session.senderStream, "peer-status", {
    role: "viewer",
    connected,
    viewerId,
    viewerCount: getConnectedViewerCount(session),
    code: session.code,
  });
}

function notifyViewersAboutSender(session, connected) {
  const payload = {
    role: "sender",
    connected,
    viewerCount: getConnectedViewerCount(session),
    code: session.code,
  };

  for (const viewer of session.viewers.values()) {
    sendEvent(viewer.stream, "peer-status", payload);
  }
}

function attachSenderEventStream(req, res, session) {
  closeClient(session.senderStream);

  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-store",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no",
  });
  res.write("retry: 1000\n\n");

  session.senderStream = res;
  session.senderConnected = true;
  session.updatedAt = Date.now();

  sendEvent(res, "session-state", buildSessionPayload(session));
  flushSenderQueue(session);
  notifyViewersAboutSender(session, true);

  const heartbeat = setInterval(() => {
    if (!res.writableEnded) {
      res.write(": ping\n\n");
    }
  }, HEARTBEAT_MS);

  req.on("close", () => {
    clearInterval(heartbeat);

    if (session.senderStream !== res) {
      return;
    }

    session.senderStream = null;
    session.senderConnected = false;
    session.updatedAt = Date.now();
    notifyViewersAboutSender(session, false);
  });
}

function attachViewerEventStream(req, res, session, viewerId) {
  const viewer = getOrCreateViewer(session, viewerId);

  closeClient(viewer.stream);

  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-store",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no",
  });
  res.write("retry: 1000\n\n");

  viewer.stream = res;
  viewer.connected = true;
  viewer.updatedAt = Date.now();
  session.updatedAt = Date.now();

  sendEvent(res, "session-state", {
    ...buildSessionPayload(session),
    viewerId,
  });
  flushViewerQueue(viewer);
  notifySenderAboutViewer(session, viewerId, true);

  const heartbeat = setInterval(() => {
    if (!res.writableEnded) {
      res.write(": ping\n\n");
    }
  }, HEARTBEAT_MS);

  req.on("close", () => {
    clearInterval(heartbeat);

    if (viewer.stream !== res) {
      return;
    }

    viewer.stream = null;
    viewer.connected = false;
    viewer.updatedAt = Date.now();
    session.viewers.delete(viewerId);
    session.updatedAt = Date.now();
    notifySenderAboutViewer(session, viewerId, false);
  });
}

async function readJson(req) {
  const body = await readBody(req);
  if (body.length === 0) {
    return {};
  }

  return JSON.parse(body.toString("utf-8"));
}

async function readBody(req, limitBytes = FRAME_MAX_BYTES) {
  const chunks = [];
  let total = 0;

  for await (const chunk of req) {
    total += chunk.length;
    if (total > limitBytes) {
      throw new Error("Body too large");
    }

    chunks.push(chunk);
  }

  return chunks.length === 0 ? Buffer.alloc(0) : Buffer.concat(chunks);
}

async function serveFile(res, fileName) {
  const filePath = join(publicDir, fileName);

  try {
    await access(filePath);
  } catch {
    sendJson(res, 404, { error: "File not found" });
    return;
  }

  res.writeHead(200, {
    "Content-Type": contentTypes[extname(fileName)] || "application/octet-stream",
    "Cache-Control": "no-store",
  });
  createReadStream(filePath).pipe(res);
}

const server = createServer(async (req, res) => {
  cleanupExpiredSessions();

  const requestUrl = new URL(req.url || "/", `http://${req.headers.host || `localhost:${port}`}`);
  const pathname = requestUrl.pathname;

  if (req.method === "GET" && pathname === "/") {
    await serveFile(res, "index.html");
    return;
  }

  if (req.method === "GET" && pathname === "/sender") {
    await serveFile(res, "sender.html");
    return;
  }

  if (req.method === "GET" && pathname === "/viewer") {
    await serveFile(res, "viewer.html");
    return;
  }

  if (req.method === "GET" && pathname === "/display") {
    await serveFile(res, "display.html");
    return;
  }

  const directDisplayMatch = pathname.match(/^\/display\/([A-Z0-9]+)$/i);
  if (req.method === "GET" && directDisplayMatch) {
    await serveFile(res, "display.html");
    return;
  }

  if (req.method === "GET" && pathname === "/styles.css") {
    await serveFile(res, "styles.css");
    return;
  }

  if (req.method === "GET" && pathname === "/app.js") {
    await serveFile(res, "app.js");
    return;
  }

  if (req.method === "POST" && pathname === "/api/sessions") {
    const session = createSession();
    sendJson(res, 201, buildSessionPayload(session));
    return;
  }

  if (req.method === "GET" && pathname === "/api/network") {
    sendJson(res, 200, buildOriginList());
    return;
  }

  const sessionMatch = pathname.match(/^\/api\/sessions\/([A-Z0-9]+)$/i);
  if (req.method === "GET" && sessionMatch) {
    const session = getSession(sessionMatch[1]);
    if (!session) {
      sendJson(res, 404, { error: "Session not found" });
      return;
    }

    sendJson(res, 200, buildSessionPayload(session));
    return;
  }

  const eventsMatch = pathname.match(/^\/api\/sessions\/([A-Z0-9]+)\/events$/i);
  if (req.method === "GET" && eventsMatch) {
    const session = getSession(eventsMatch[1]);
    const role = requestUrl.searchParams.get("role");

    if (!session) {
      sendJson(res, 404, { error: "Session not found" });
      return;
    }

    if (role === "sender") {
      attachSenderEventStream(req, res, session);
      return;
    }

    if (role === "viewer") {
      const viewerId = normalizeViewerId(requestUrl.searchParams.get("viewerId"));

      if (!viewerId) {
        sendJson(res, 400, { error: "Invalid viewerId" });
        return;
      }

      attachViewerEventStream(req, res, session, viewerId);
      return;
    }

    sendJson(res, 400, { error: "Invalid role" });
    return;
  }

  const messagesMatch = pathname.match(/^\/api\/sessions\/([A-Z0-9]+)\/messages$/i);
  if (req.method === "POST" && messagesMatch) {
    const session = getSession(messagesMatch[1]);

    if (!session) {
      sendJson(res, 404, { error: "Session not found" });
      return;
    }

    try {
      const body = await readJson(req);
      const from = body.from;
      const type = body.type;
      const data = body.data ?? null;
      const viewerId = normalizeViewerId(body.viewerId);

      if ((from !== "sender" && from !== "viewer") || typeof type !== "string") {
        sendJson(res, 400, { error: "Invalid signaling payload" });
        return;
      }

      const message = {
        code: session.code,
        from,
        type,
        data,
        viewerId,
        sentAt: Date.now(),
      };

      if (from === "viewer") {
        if (!viewerId) {
          sendJson(res, 400, { error: "viewerId is required for viewer messages" });
          return;
        }

        getOrCreateViewer(session, viewerId);
        queueOrSendToSender(session, message);
        sendJson(res, 202, { ok: true });
        return;
      }

      if (!viewerId) {
        sendJson(res, 400, { error: "viewerId is required for sender messages" });
        return;
      }

      const delivered = queueOrSendToViewer(session, viewerId, message);
      sendJson(res, 202, { ok: true, delivered });
      return;
    } catch {
      sendJson(res, 400, { error: "Malformed JSON body" });
      return;
    }
  }

  const frameMetaMatch = pathname.match(/^\/api\/sessions\/([A-Z0-9]+)\/frame\/meta$/i);
  if (req.method === "GET" && frameMetaMatch) {
    const session = getSession(frameMetaMatch[1]);

    if (!session) {
      sendJson(res, 404, { error: "Session not found" });
      return;
    }

    sendJson(res, 200, {
      available: Boolean(session.latestFrame),
      updatedAt: session.latestFrame?.updatedAt || null,
      sequence: session.latestFrame?.sequence || 0,
    });
    return;
  }

  const frameMatch = pathname.match(/^\/api\/sessions\/([A-Z0-9]+)\/frame$/i);
  if (frameMatch && (req.method === "POST" || req.method === "GET" || req.method === "DELETE")) {
    const session = getSession(frameMatch[1]);

    if (!session) {
      sendJson(res, 404, { error: "Session not found" });
      return;
    }

    if (req.method === "POST") {
      try {
        const body = await readBody(req);
        if (body.length === 0) {
          sendJson(res, 400, { error: "Frame body is empty" });
          return;
        }

        const nextSequence = (session.latestFrame?.sequence || 0) + 1;
        session.latestFrame = {
          buffer: body,
          contentType: req.headers["content-type"] || "image/jpeg",
          updatedAt: Date.now(),
          sequence: nextSequence,
        };
        session.updatedAt = Date.now();

        sendJson(res, 202, { ok: true, sequence: nextSequence });
        return;
      } catch (error) {
        const statusCode = error instanceof Error && error.message === "Body too large" ? 413 : 400;
        sendJson(res, statusCode, {
          error: error instanceof Error ? error.message : "Frame upload failed",
        });
        return;
      }
    }

    if (req.method === "DELETE") {
      session.latestFrame = null;
      session.updatedAt = Date.now();
      sendJson(res, 200, { ok: true });
      return;
    }

    if (!session.latestFrame) {
      sendJson(res, 404, { error: "Frame not available" });
      return;
    }

    res.writeHead(200, {
      "Content-Type": session.latestFrame.contentType,
      "Content-Length": session.latestFrame.buffer.length,
      "Cache-Control": "no-store, no-cache, must-revalidate, private",
      Pragma: "no-cache",
    });
    res.end(session.latestFrame.buffer);
    return;
  }

  sendJson(res, 404, { error: "Not found" });
});

server.listen(port, "0.0.0.0", () => {
  const { localhostOrigin, lanOrigins } = buildOriginList();
  console.log(`Local Screen Stream running on ${localhostOrigin}`);

  if (lanOrigins.length === 0) {
    console.log("No LAN address detected yet. Connect to Wi-Fi or LAN to access from the TV.");
    return;
  }

  console.log("Open from TV:");
  for (const origin of lanOrigins) {
    console.log(`  ${origin}/viewer`);
  }
});
