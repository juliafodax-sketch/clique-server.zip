'use strict';

// Clique do Universo — servidor do jogo + relay de salas (sem banco de dados).
// HTTP: GET / serve o jogo (public/index.html), GET /assets/musica.mp3 a
// musica (com Range, pro Safari do iPhone), GET /health o JSON de status.
// WebSocket (mesma porta): relay das salas do Duo.
// Protocolo (JSON):
//   Host  -> {t:"create"}                 <- {t:"created", code:"123456"}
//   Guest -> {t:"join", code:"123456"}    <- {t:"joined", code}  (host recebe {t:"peer-joined"})
//   Ambos -> {t:"msg", data:<qualquer>}   -> repassado como {t:"msg", data} ao outro jogador
//   Ambos -> {t:"ping"}                   <- {t:"pong"}
//   Erros -> {t:"error", code:"room-not-found"|"room-full"|..., message:"..."}
//   Saída de um jogador -> o outro recebe {t:"peer-left"}

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 256 * 1024; // 256 KB por mensagem
const HEARTBEAT_MS = 25 * 1000;
const PUBLIC_DIR = path.join(__dirname, 'public');

const CONTENT_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.mp3': 'audio/mpeg',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.txt': 'text/plain; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

// Serve um arquivo de public/ com Range (audio no iOS) e sem deixar
// escapar da pasta (path traversal).
function serveStatic(req, res, urlPath) {
  let decoded;
  try {
    decoded = decodeURIComponent(urlPath);
  } catch (e) {
    sendJson(res, 400, { ok: false, error: 'bad-path' });
    return;
  }
  const filePath = path.normalize(path.join(PUBLIC_DIR, decoded));
  if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + path.sep)) {
    sendJson(res, 403, { ok: false, error: 'forbidden' });
    return;
  }

  fs.stat(filePath, (err, stat) => {
    if ((err || !stat.isFile()) && decoded === '/index.html') {
      // Fallback: index.html solto na raiz do repo (upload pelo celular).
      const rootIndex = path.join(__dirname, 'index.html');
      fs.stat(rootIndex, (err2, stat2) => {
        if (err2 || !stat2.isFile()) {
          sendJson(res, 404, { ok: false, error: 'not-found' });
          return;
        }
        streamFile(req, res, rootIndex, stat2);
      });
      return;
    }
    if (err || !stat.isFile()) {
      sendJson(res, 404, { ok: false, error: 'not-found' });
      return;
    }
    streamFile(req, res, filePath, stat);
  });
}

function streamFile(req, res, filePath, stat) {
    const type = CONTENT_TYPES[path.extname(filePath).toLowerCase()] ||
      'application/octet-stream';
    const isHtml = type.startsWith('text/html');
    const headers = {
      'Content-Type': type,
      'Accept-Ranges': 'bytes',
      'Last-Modified': stat.mtime.toUTCString(),
      // Jogo sempre fresco (atualiza sem cache velho); musica pode
      // ficar em cache um dia pra nao baixar 1,8 MB toda vez.
      'Cache-Control': isHtml
        ? 'no-cache, must-revalidate'
        : 'public, max-age=86400',
    };

    const range = req.headers.range;
    const m = typeof range === 'string' && /^bytes=(\d*)-(\d*)$/.exec(range.trim());
    if (m && (m[1] !== '' || m[2] !== '')) {
      let start, end;
      if (m[1] === '') {
        // Sufixo: ultimos N bytes.
        const n = parseInt(m[2], 10);
        if (!n) {
          res.writeHead(416, { 'Content-Range': `bytes */${stat.size}` });
          res.end();
          return;
        }
        start = Math.max(0, stat.size - n);
        end = stat.size - 1;
      } else {
        start = parseInt(m[1], 10);
        end = m[2] === '' ? stat.size - 1 : Math.min(parseInt(m[2], 10), stat.size - 1);
      }
      if (start > end || start >= stat.size) {
        res.writeHead(416, { 'Content-Range': `bytes */${stat.size}` });
        res.end();
        return;
      }
      headers['Content-Range'] = `bytes ${start}-${end}/${stat.size}`;
      headers['Content-Length'] = end - start + 1;
      res.writeHead(206, headers);
      if (req.method === 'HEAD') { res.end(); return; }
      fs.createReadStream(filePath, { start, end }).pipe(res);
      return;
    }

    headers['Content-Length'] = stat.size;
    res.writeHead(200, headers);
    if (req.method === 'HEAD') { res.end(); return; }
    fs.createReadStream(filePath).pipe(res);
}

// code -> { host: ws, guest: ws|null }
const rooms = new Map();

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function sendError(ws, code, message) {
  send(ws, { t: 'error', code, message });
}

function generateCode() {
  for (let i = 0; i < 100; i++) {
    const code = String(Math.floor(100000 + Math.random() * 900000));
    if (!rooms.has(code)) return code;
  }
  // Extremamente improvável: varre em ordem até achar um livre.
  for (let n = 100000; n <= 999999; n++) {
    const code = String(n);
    if (!rooms.has(code)) return code;
  }
  return null;
}

// Remove o jogador da sala dele (se houver) e avisa o outro.
function leaveRoom(ws) {
  const code = ws._roomCode;
  if (!code) return;
  ws._roomCode = null;
  ws._role = null;

  const room = rooms.get(code);
  if (!room) return;

  if (room.host === ws) {
    // Host saiu: a sala acaba.
    rooms.delete(code);
    if (room.guest) {
      room.guest._roomCode = null;
      room.guest._role = null;
      send(room.guest, { t: 'peer-left' });
    }
  } else if (room.guest === ws) {
    room.guest = null;
    send(room.host, { t: 'peer-left' });
  }
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Range');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    sendJson(res, 405, { ok: false, error: 'method-not-allowed' });
    return;
  }

  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/health') {
    sendJson(res, 200, {
      ok: true,
      service: 'clique-universo-server',
      rooms: rooms.size,
    });
    return;
  }
  if (urlPath === '/' || urlPath === '/index.html') {
    serveStatic(req, res, '/index.html');
    return;
  }
  serveStatic(req, res, urlPath);
});

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD });

wss.on('connection', (ws) => {
  ws._roomCode = null;
  ws._role = null;
  ws.isAlive = true;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let m;
    try {
      m = JSON.parse(raw.toString());
    } catch (e) {
      sendError(ws, 'bad-json', 'Mensagem inválida');
      return;
    }
    if (!m || typeof m.t !== 'string') {
      sendError(ws, 'bad-message', 'Mensagem inválida');
      return;
    }

    switch (m.t) {
      case 'ping':
        send(ws, { t: 'pong' });
        break;

      case 'create': {
        leaveRoom(ws); // sai de uma sala anterior, se houver
        const code = generateCode();
        if (!code) {
          sendError(ws, 'no-codes', 'Sem códigos disponíveis, tente de novo');
          break;
        }
        rooms.set(code, { host: ws, guest: null });
        ws._roomCode = code;
        ws._role = 'host';
        send(ws, { t: 'created', code });
        break;
      }

      case 'join': {
        const code = String(m.code || '').trim();
        const room = rooms.get(code);
        if (!room) {
          sendError(ws, 'room-not-found', 'Sala não encontrada');
          break;
        }
        if (room.host === ws || room.guest === ws) {
          send(ws, { t: 'joined', code });
          break;
        }
        if (room.guest) {
          sendError(ws, 'room-full', 'Sala cheia');
          break;
        }
        leaveRoom(ws); // sai de uma sala anterior, se houver
        room.guest = ws;
        ws._roomCode = code;
        ws._role = 'guest';
        send(ws, { t: 'joined', code });
        send(room.host, { t: 'peer-joined' });
        break;
      }

      case 'msg': {
        const room = ws._roomCode ? rooms.get(ws._roomCode) : null;
        if (!room) break; // sem sala: ignora em silêncio
        const peer = room.host === ws ? room.guest : room.host;
        if (!peer) break; // parceiro ainda não entrou: descarta em silêncio
        send(peer, { t: 'msg', data: m.data });
        break;
      }

      default:
        sendError(ws, 'unknown-type', 'Tipo de mensagem desconhecido');
    }
  });

  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => leaveRoom(ws));
});

// Heartbeat: ping a cada 25s; quem não responder é derrubado.
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { /* conexão já fechando */ }
  }
}, HEARTBEAT_MS);
heartbeat.unref();

server.listen(PORT, () => {
  console.log(`clique-universo-server ouvindo na porta ${PORT}`);
});
