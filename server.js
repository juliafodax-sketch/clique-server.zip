'use strict';

// Clique do Universo — servidor do jogo + relay de salas (sem banco de dados).
// HTTP: GET / serve o jogo (public/index.html), GET /assets/musica.mp3 a
// musica (com Range, pro Safari do iPhone), GET /health o JSON de status.
// WebSocket (mesma porta): relay das salas do Trio (até 4 jogadores:
// quem cria + 3 convidados).
// Protocolo (JSON):
//   Host  -> {t:"create"}                 <- {t:"room", code, count:1, capacity:4, host:true}
//   Guest -> {t:"join", code:"123456"}    <- {t:"joined", code, count, capacity:4, host:false}
//                                            (quem já estava recebe {t:"peer-joined", count})
//   Todos -> {t:"msg", data:<qualquer>}   -> repassado a TODOS os outros da sala como
//                                            {t:"msg", data, from:"host"|"guest", id:<id de quem mandou>}
//   Todos -> {t:"ping"}                   <- {t:"pong"}
//   Erros -> {t:"error", reason:"room-not-found"|"room-full", code:<idem>, message:"..."}
//   Convidado sai/cai -> os outros recebem {t:"peer-left", count}
//   Host sai/cai -> convidados recebem {t:"host-left"}, o servidor fecha
//                   as conexões deles e a sala é apagada

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 256 * 1024; // 256 KB por mensagem
const HEARTBEAT_MS = 25 * 1000;
const PUBLIC_DIR = path.join(__dirname, 'public');
const ROOM_CAPACITY = 4; // host + 3 convidados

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

// code -> { host: ws, members: [ws, ...] }  (host é sempre members[0])
const rooms = new Map();
let nextPlayerId = 1;

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function sendError(ws, reason, message) {
  // reason é o campo do protocolo; code/message ficam por compatibilidade.
  send(ws, { t: 'error', reason, code: reason, message });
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

// Remove o jogador da sala dele (se houver) e avisa os outros.
// Host saiu: a sala acaba — convidados recebem host-left e o servidor
// fecha as conexões deles. Convidado saiu: os outros recebem
// peer-left com a nova contagem e a sala continua.
function leaveRoom(ws) {
  const code = ws._roomCode;
  if (!code) return;
  ws._roomCode = null;
  ws._role = null;

  const room = rooms.get(code);
  if (!room) return;

  if (room.host === ws) {
    rooms.delete(code);
    for (const member of room.members) {
      if (member === ws) continue;
      member._roomCode = null;
      member._role = null;
      send(member, { t: 'host-left' });
      try { member.close(); } catch (e) { /* já fechando */ }
    }
    room.members.length = 0;
    return;
  }

  const idx = room.members.indexOf(ws);
  if (idx >= 0) room.members.splice(idx, 1);
  const count = room.members.length;
  for (const member of room.members) {
    send(member, { t: 'peer-left', count });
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
    let players = 0;
    for (const room of rooms.values()) players += room.members.length;
    sendJson(res, 200, {
      ok: true,
      service: 'clique-universo-server',
      rooms: rooms.size,
      players,
      capacity: ROOM_CAPACITY,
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
  ws._id = nextPlayerId++;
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
        rooms.set(code, { host: ws, members: [ws] });
        ws._roomCode = code;
        ws._role = 'host';
        send(ws, { t: 'room', code, count: 1, capacity: ROOM_CAPACITY, host: true });
        break;
      }

      case 'join': {
        const code = String(m.code || '').trim();
        const room = rooms.get(code);
        if (!room) {
          sendError(ws, 'room-not-found', 'Sala não encontrada');
          break;
        }
        if (room.members.includes(ws)) {
          // Já está nesta sala: responde o estado atual, sem duplicar.
          if (room.host === ws) {
            send(ws, { t: 'room', code, count: room.members.length, capacity: ROOM_CAPACITY, host: true });
          } else {
            send(ws, { t: 'joined', code, count: room.members.length, capacity: ROOM_CAPACITY, host: false });
          }
          break;
        }
        if (room.members.length >= ROOM_CAPACITY) {
          sendError(ws, 'room-full', 'Sala cheia');
          break;
        }
        leaveRoom(ws); // sai de uma sala anterior, se houver
        const existing = room.members.slice();
        room.members.push(ws);
        ws._roomCode = code;
        ws._role = 'guest';
        const count = room.members.length;
        send(ws, { t: 'joined', code, count, capacity: ROOM_CAPACITY, host: false });
        for (const member of existing) {
          send(member, { t: 'peer-joined', count });
        }
        break;
      }

      case 'msg': {
        const room = ws._roomCode ? rooms.get(ws._roomCode) : null;
        if (!room) break; // sem sala: ignora em silêncio
        const from = room.host === ws ? 'host' : 'guest';
        for (const member of room.members) {
          if (member === ws) continue;
          send(member, { t: 'msg', data: m.data, from, id: ws._id });
        }
        break;
      }

      case 'leave':
        leaveRoom(ws);
        break;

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
