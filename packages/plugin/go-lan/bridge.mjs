import http from 'node:http';
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { createRequire } from 'node:module';

// A LAN peer opens exactly two logical services through the Go Gateway.  Each
// accepted Duplex is a private byte pipe for one service; it is not a port on
// the desktop and it cannot carry arbitrary HTTP to anything else on the host.
const AGENTS_HOST = 'dsh-go-agents-only.invalid';
const DSH_HOST = '127.0.0.1:43127';
const DSH_WS_PATH = '/api/remote.mux';
const AGENTS_COOKIE = 'dsh-go-agents-auth';
const SESSION_MAX_AGE = 2592000;
const MAX_SESSION_COOKIES = 16;
const MAX_HTTP_BODY_BYTES = 8 * 1024 * 1024;
const MAX_JSON_RESPONSE_BYTES = 32 * 1024 * 1024;
const MAX_WS_INBOUND_BYTES = 8 * 1024 * 1024;
const MAX_WS_OUTBOUND_BYTES = 16 * 1024 * 1024;
const MAX_ERROR_DETAILS_BYTES = 64 * 1024;
const MAX_MUX_STREAMS = 256;
const MAX_UPLINK_ITEMS = 1024;
const MAX_UPLINK_BYTES = 8 * 1024 * 1024;
const MAX_RPC_ID_LENGTH = 200;
const MAX_ENDPOINT_LENGTH = 200;
// DSH endpoint names are slash-separated identifiers (for example
// `session/list` or `$events/result`).  Empty and dot segments, encoded
// separators and other paths are never normalized into an endpoint.
const ENDPOINT_PATTERN = /^[A-Za-z0-9_$][A-Za-z0-9_$.-]*(?:\/[A-Za-z0-9_$][A-Za-z0-9_$.-]*)*$/;

function parseTarget(req, base) {
  const raw = typeof req.url === 'string' ? req.url : '';
  if (!raw.startsWith('/')) return null;
  let url;
  try { url = new URL(raw, base); } catch { return null; }
  const queryAt = raw.indexOf('?');
  const rawPath = queryAt >= 0 ? raw.slice(0, queryAt) : raw;
  return { url, rawPath };
}

function isPlainObject(value) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function safeEqual(left, right) {
  if (typeof left !== 'string' || typeof right !== 'string') return false;
  const a = Buffer.from(left, 'utf8');
  const b = Buffer.from(right, 'utf8');
  if (a.length !== b.length) {
    // Keep the comparison cost independent of which byte differed.
    timingSafeEqual(a, a);
    return false;
  }
  return timingSafeEqual(a, b);
}

function parseCookies(header) {
  const cookies = new Map();
  if (typeof header !== 'string') return cookies;
  for (const part of header.split(';')) {
    const at = part.indexOf('=');
    if (at < 0) continue;
    const name = part.slice(0, at).trim();
    if (!name || cookies.has(name)) continue;
    let value = part.slice(at + 1).trim();
    if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) value = value.slice(1, -1);
    cookies.set(name, value);
  }
  return cookies;
}

function oneQueryValue(url, name) {
  const values = url.searchParams.getAll(name);
  return values.length === 1 ? values[0] : null;
}

function isJsonContentType(req) {
  const header = req.headers['content-type'];
  if (typeof header !== 'string') return false;
  return header.split(';', 1)[0].trim().toLowerCase() === 'application/json';
}

function safeAbort(controller) {
  if (controller.signal.aborted) return;
  try { controller.abort(); } catch { /* provider listeners must not break cleanup */ }
}

function writeResponse(res, status, headers, body, onFinished) {
  if (res.destroyed || res.writableEnded) return;
  try {
    res.writeHead(status, headers);
    res.end(body, onFinished);
  } catch {
    try { res.destroy(); } catch { /* already gone */ }
  }
}

function writeBytes(res, status, contentType, body, headers = {}, onFinished) {
  const buffer = Buffer.isBuffer(body) ? body : Buffer.from(String(body), 'utf8');
  writeResponse(res, status, {
    'Content-Type': contentType,
    'Content-Length': String(buffer.length),
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    ...headers,
  }, buffer, onFinished);
}

function writeJson(res, status, value, headers = {}) {
  writeBytes(res, status, 'application/json; charset=utf-8', JSON.stringify(value), headers);
}

function writeText(res, status, text, headers = {}, onFinished) {
  writeBytes(res, status, 'text/plain; charset=utf-8', text, headers, onFinished);
}

function rejectUpgrade(socket, status, message) {
  if (!socket || socket.destroyed) return;
  const body = Buffer.from(JSON.stringify({ error: { code: status === 401 ? 'unauthorized' : status === 403 ? 'forbidden' : 'unavailable', message } }), 'utf8');
  const head = [
    `HTTP/1.1 ${status} ${http.STATUS_CODES[status] || 'Error'}`,
    'Content-Type: application/json; charset=utf-8',
    `Content-Length: ${body.length}`,
    'Cache-Control: no-store',
    'Connection: close',
    '',
    '',
  ].join('\r\n');
  try {
    socket.write(Buffer.concat([Buffer.from(head, 'latin1'), body]), () => {
      try { socket.destroy(); } catch { /* already gone */ }
    });
  } catch {
    try { socket.destroy(); } catch { /* already gone */ }
  }
}

function augmentDuplex(duplex) {
  // http.Server and ws only need the Duplex surface.  These optional methods
  // are present on net.Socket; harmless stand-ins keep both stacks portable.
  for (const name of ['setTimeout', 'setNoDelay', 'setKeepAlive']) {
    if (typeof duplex[name] !== 'function') {
      try { duplex[name] = function socketOptionStub() { return this; }; } catch { /* frozen pipe */ }
    }
  }
  if (typeof duplex.ref !== 'function') {
    try { duplex.ref = function refStub() { return this; }; } catch { /* ignore */ }
  }
  if (typeof duplex.unref !== 'function') {
    try { duplex.unref = function unrefStub() { return this; }; } catch { /* ignore */ }
  }
  if (typeof duplex.destroySoon !== 'function') {
    try { duplex.destroySoon = function destroySoon() { this.destroy(); }; } catch { /* ignore */ }
  }
}

function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    const declared = Number(req.headers['content-length']);
    if (Number.isFinite(declared) && declared > limit) {
      reject(Object.assign(new Error('Request body too large.'), { code: 'TOO_LARGE' }));
      return;
    }
    let size = 0;
    let settled = false;
    const chunks = [];
    const cleanup = () => {
      req.off('data', onData);
      req.off('end', onEnd);
      req.off('error', onError);
      req.off('aborted', onAborted);
      req.off('close', onClose);
    };
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      cleanup();
      fn(value);
    };
    const onData = chunk => {
      size += chunk.length;
      if (size > limit) {
        finish(reject, Object.assign(new Error('Request body too large.'), { code: 'TOO_LARGE' }));
        return;
      }
      chunks.push(chunk);
    };
    const onEnd = () => finish(resolve, Buffer.concat(chunks, size));
    const onError = () => finish(reject, Object.assign(new Error('Request aborted.'), { code: 'ABORTED' }));
    const onAborted = onError;
    const onClose = () => {
      if (!req.complete) finish(reject, Object.assign(new Error('Request aborted.'), { code: 'ABORTED' }));
    };
    req.on('data', onData);
    req.on('end', onEnd);
    req.on('error', onError);
    req.on('aborted', onAborted);
    req.on('close', onClose);
  });
}

function makeUplink(maxItems, maxBytes) {
  const queue = [];
  const waiters = [];
  let bytes = 0;
  let ended = false;

  const settleWaiting = () => {
    while (waiters.length) {
      const waiter = waiters.shift();
      waiter.resolve({ done: true, value: undefined });
    }
  };
  const end = () => {
    if (ended) return;
    ended = true;
    // A graceful half-close means "no more input", not "discard input".
    // Already queued items remain available to the stream provider.
    settleWaiting();
  };
  const discard = () => {
    if (ended && queue.length === 0) return;
    ended = true;
    queue.length = 0;
    bytes = 0;
    settleWaiting();
  };
  const push = (value, size) => {
    if (ended) return 'ended';
    if (waiters.length) {
      waiters.shift().resolve({ done: false, value });
      return 'accepted';
    }
    if (queue.length >= maxItems || bytes + size > maxBytes) return 'full';
    queue.push({ value, size });
    bytes += size;
    return 'accepted';
  };
  const iterable = {
    [Symbol.asyncIterator]() {
      return {
        next() {
          if (queue.length) {
            const entry = queue.shift();
            bytes -= entry.size;
            return Promise.resolve({ done: false, value: entry.value });
          }
          if (ended) return Promise.resolve({ done: true, value: undefined });
          return new Promise(resolve => { waiters.push({ resolve }); });
        },
        return() {
          // The consumer stopped reading; buffered input is no longer useful.
          discard();
          return Promise.resolve({ done: true, value: undefined });
        },
      };
    },
  };
  return { iterable, push, end, discard };
}

function frameSize(value) {
  let text;
  try { text = JSON.stringify(value); } catch { return null; }
  if (text === undefined) return 2;
  return Buffer.byteLength(text, 'utf8');
}

function errorFrame(streamId, error) {
  let details = isPlainObject(error?.details) ? error.details : {};
  if (Object.keys(details).length > 0) {
    try {
      if (Buffer.byteLength(JSON.stringify(details), 'utf8') > MAX_ERROR_DETAILS_BYTES) details = {};
    } catch {
      details = {};
    }
  }
  return {
    type: 'error',
    streamId,
    error: {
      code: typeof error?.code === 'string' && error.code ? error.code : 'FAILED',
      message: typeof error?.message === 'string' && error.message ? error.message.slice(0, 2000) : 'Remote stream failed.',
      details,
    },
  };
}

// A WebSocket cannot interleave two application messages. Submit only one
// bulk item at a time so that later live frames, approvals and cancellations
// get a chance between snapshots. Each stream still awaits its previous item.
function bulkLane() {
  const waiting = new Set();
  let busy = false, queued = 0;
  const advance = () => {
    const next = waiting.values().next().value;
    if (next) next();
    else busy = false;
  };
  return (bytes, send, signal) => {
    if (signal.aborted) return { ok: false };
    if (busy && queued + bytes > 2 * MAX_WS_OUTBOUND_BYTES) return { ok: false, full: true };
    return new Promise(resolve => {
      const remove = () => {
        if (waiting.delete(start)) queued -= bytes;
        signal.removeEventListener('abort', cancel);
      };
      const cancel = () => { remove(); resolve({ ok: false }); };
      const start = () => {
        remove();
        busy = true;
        send().then(resolve, () => resolve({ ok: false })).finally(() => setImmediate(advance));
      };
      if (!busy) return start();
      queued += bytes;
      waiting.add(start);
      signal.addEventListener('abort', cancel, { once: true });
    });
  };
}

async function sendWsJson(ws, frame, bulk, signal) {
  let text;
  try { text = JSON.stringify(frame); } catch { return { ok: false, serialization: true }; }
  if (typeof text !== 'string') return { ok: false, serialization: true };
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes > MAX_WS_OUTBOUND_BYTES) return { ok: false, oversized: true };
  if (ws.readyState !== 1) return { ok: false };
  const send = () => new Promise(resolve => {
    let done = false;
    const finish = result => {
      if (done) return;
      done = true;
      resolve(result);
    };
    try {
      ws.send(text, error => finish(error ? { ok: false } : { ok: true, bytes }));
    } catch {
      finish({ ok: false });
    }
  });
  return bulk && bytes > 64 * 1024 ? bulk(bytes, send, signal) : send();
}

function closeLateIterable(iterable) {
  if (!iterable || typeof iterable !== 'object') return;
  try {
    const iterator = typeof iterable[Symbol.asyncIterator] === 'function' ? iterable[Symbol.asyncIterator]() : iterable;
    if (iterator && typeof iterator.return === 'function') {
      Promise.resolve(iterator.return()).catch(() => {});
    }
  } catch { /* release best effort */ }
}

function raceSignal(promise, signal, onLateValue) {
  if (signal.aborted) {
    Promise.resolve(promise).then(onLateValue, () => {});
    return Promise.reject(signal.reason || new Error('Aborted.'));
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason || new Error('Aborted.'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    Promise.resolve(promise).then(value => {
      if (settled) {
        if (onLateValue) {
          try { onLateValue(value); } catch { /* ignore */ }
        }
        return;
      }
      settled = true;
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, error => {
      if (settled) return;
      settled = true;
      signal.removeEventListener('abort', onAbort);
      reject(error);
    });
  });
}

function makeBootHtml(version) {
  const rev = createHash('sha256').update(`dsh-go-lan\0${version}`).digest('hex').slice(0, 16);
  const json = JSON.stringify({ rev, release: { version }, entries: [] })
    .replace(/</g, '\\u003c')
    .replace(/>/g, '\\u003e')
    .replace(/&/g, '\\u0026')
    .replace(/\u2028/g, '\\u2028')
    .replace(/\u2029/g, '\\u2029');
  return [
    '<!doctype html>',
    '<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">',
    '<title>DeepSeek Harness</title></head><body>',
    `<script>globalThis["__DSH_BOOT__"] = ${json};</script>`,
    '</body></html>',
  ].join('');
}

/**
 * Create a virtual Go Gateway endpoint pair for one authenticated LAN device.
 * No TCP listener is created.  `accept` mounts a private service pipe provided
 * by the Gateway; `close` aborts work and tears down every accepted pipe.
 *
 * `token` is the per-connection token returned by the Gateway handshake.
 */
export function createGoBridge(options = {}) {
  const { token, dispatch, openStream, WebSocketServer, version, name } = options;
  if (typeof token !== 'string' || token.length === 0) throw new TypeError('token must be a non-empty string');
  if (typeof dispatch !== 'function') throw new TypeError('dispatch must be a function');
  if (typeof openStream !== 'function') throw new TypeError('openStream must be a function');

  const bridgeVersion = typeof version === 'string' && version.length > 0 ? version : '0.0.0';
  const bridgeName = typeof name === 'string' && name.length > 0 ? name : 'dsh-go-lan';
  const bootHtml = Buffer.from(makeBootHtml(bridgeVersion), 'utf8');

  // The phone never receives the Gateway token as a DSH login token.  The
  // virtual launch token and session cookies live only for this bridge.
  const dshLaunchToken = randomBytes(32).toString('base64url');
  const cookieName = `dsh-auth-${createHash('sha256').update(DSH_HOST).digest('base64url')}`;
  const dshSessions = new Set();

  let closed = false;
  let wss;
  let wssUnavailable = false;
  const accepted = new WeakSet();
  const connections = new Set();
  const controllers = new Set();
  const muxClients = new Set();

  const dispatchResult = result => {
    if (!result || typeof result !== 'object') {
      return { ok: false, error: { code: 'internal_error', message: 'Invalid remote response.', details: {} } };
    }
    if (result.ok === true) {
      return result.value === undefined ? { ok: true } : { ok: true, value: result.value };
    }
    if (result.ok === false) {
      const error = result.error && typeof result.error === 'object' ? result.error : {};
      return {
        ok: false,
        error: {
          code: typeof error.code === 'string' && error.code ? error.code : 'unknown',
          message: typeof error.message === 'string' ? error.message : 'Host returned an error without a message.',
          details: isPlainObject(error.details) ? error.details : {},
        },
      };
    }
    return { ok: false, error: { code: 'internal_error', message: 'Invalid remote response.', details: {} } };
  };

  const agentsOriginAllowed = req => {
    const origin = req.headers.origin;
    if (origin === undefined) return true;
    return typeof req.headers.host === 'string' && req.headers.host.length > 0 && origin === `http://${req.headers.host}`;
  };
  const dshOriginAllowed = req => {
    const origin = req.headers.origin;
    if (origin === undefined) return true;
    return typeof origin === 'string' && origin === `http://${DSH_HOST}`;
  };
  const hasDshHost = req => typeof req.headers.host === 'string' && req.headers.host.toLowerCase() === DSH_HOST;

  const agentsAuthorized = req => {
    const cookie = parseCookies(req.headers.cookie).get(AGENTS_COOKIE);
    if (typeof cookie === 'string' && safeEqual(cookie, token)) return true;
    const authorization = req.headers.authorization;
    return typeof authorization === 'string' && authorization.startsWith('Bearer ') && safeEqual(authorization.slice(7).trim(), token);
  };
  const dshAuthorized = req => {
    const value = parseCookies(req.headers.cookie).get(cookieName);
    if (typeof value !== 'string' || !value.startsWith('v1.')) return false;
    let valid = false;
    for (const known of dshSessions) {
      if (safeEqual(value, known)) valid = true;
    }
    return valid;
  };
  const mintDshSession = () => {
    const value = `v1.${randomBytes(32).toString('base64url')}`;
    dshSessions.add(value);
    while (dshSessions.size > MAX_SESSION_COOKIES) {
      const oldest = dshSessions.values().next().value;
      dshSessions.delete(oldest);
    }
    return value;
  };

  const trackController = controller => {
    controllers.add(controller);
    return () => { controllers.delete(controller); };
  };

  const requestContext = (req, res) => {
    const controller = new AbortController();
    const untrack = trackController(controller);
    const onClose = () => {
      if (!res.writableEnded) safeAbort(controller);
    };
    res.on('close', onClose);
    return {
      controller,
      release() {
        res.off('close', onClose);
        untrack();
      },
    };
  };

  const agentsHandler = async (req, res) => {
    const context = requestContext(req, res);
    try {
      const target = parseTarget(req, `http://${AGENTS_HOST}`);
      if (!target) {
        writeJson(res, 400, { error: { code: 'bad_request', message: 'Invalid request URL.' } });
        return;
      }
      const { url, rawPath } = target;
      if (!agentsOriginAllowed(req)) {
        writeJson(res, 403, { error: { code: 'forbidden', message: 'Origin is not allowed.' } });
        return;
      }
      // Browser-style login is also accepted by the original Go agent host:
      // GET /?token=<handshake token> -> 303 + HttpOnly cookie.  It is the only
      // route that accepts a token in a URL; the desktop token is never used.
      if (rawPath === '/' && req.method === 'GET' && url.searchParams.has('token')) {
        const supplied = oneQueryValue(url, 'token');
        if (supplied === null || !safeEqual(supplied, token)) {
          writeJson(res, 401, { error: { code: 'unauthorized', message: 'Invalid token.' } });
          return;
        }
        writeResponse(res, 303, {
          'Location': '/',
          'Set-Cookie': `${AGENTS_COOKIE}=${token}; Max-Age=${SESSION_MAX_AGE}; Path=/; HttpOnly; SameSite=Strict`,
          'Content-Length': '0',
          'Cache-Control': 'no-store',
        }, Buffer.alloc(0));
        return;
      }
      if (!agentsAuthorized(req)) {
        writeJson(res, 401, { error: { code: 'unauthorized', message: 'Authentication required.' } });
        return;
      }
      if (rawPath === '/' && req.method === 'GET') {
        writeJson(res, 200, { name: bridgeName, version: bridgeVersion, protocol: 1 });
        return;
      }
      if (rawPath === '/dsh-go/v1/agent-host') {
        if (req.method !== 'GET') {
          writeJson(res, 403, { error: { code: 'forbidden', message: 'Agent host management is not available on this connection.' } });
          return;
        }
        if (url.searchParams.get('ping') === '1') {
          writeJson(res, 200, { v: 1, version: bridgeVersion, name: bridgeName });
        } else {
          writeJson(res, 200, {
            name: bridgeName,
            version: bridgeVersion,
            build: null,
            restarting: false,
            autostart: { supported: false, on: false, needsLogin: false },
          });
        }
        return;
      }
      if (rawPath === '/dsh-go/v1/dsh') {
        if (req.method === 'GET') {
          writeJson(res, 200, {
            installed: true,
            version: bridgeVersion,
            running: true,
            port: Number(DSH_HOST.slice(DSH_HOST.lastIndexOf(':') + 1)),
            token: dshLaunchToken,
          });
        } else {
          writeJson(res, 403, { error: { code: 'forbidden', message: 'DSH management is not available on this connection.' } });
        }
        return;
      }
      writeJson(res, 404, { error: { code: 'not_found', message: 'Not found.' } });
    } catch {
      if (!context.controller.signal.aborted) {
        writeJson(res, 500, { error: { code: 'internal_error', message: 'Internal bridge error.' } });
      }
    } finally {
      context.release();
    }
  };

  const dshHandler = async (req, res) => {
    const context = requestContext(req, res);
    try {
      const target = parseTarget(req, `http://${DSH_HOST}`);
      if (!target) {
        writeJson(res, 400, { error: { code: 'bad_request', message: 'Invalid request URL.' } });
        return;
      }
      const { url, rawPath } = target;
      if (!hasDshHost(req)) {
        writeJson(res, 403, { error: { code: 'forbidden', message: 'Unexpected Host header.' } });
        return;
      }
      if (!dshOriginAllowed(req)) {
        writeJson(res, 403, { error: { code: 'forbidden', message: 'Origin is not allowed.' } });
        return;
      }
      if (rawPath === '/' && req.method === 'GET' && url.searchParams.has('token')) {
        const supplied = oneQueryValue(url, 'token');
        if (supplied === null || !safeEqual(supplied, dshLaunchToken)) {
          writeJson(res, 401, { error: { code: 'unauthorized', message: 'Launch token rejected.' } });
          return;
        }
        const value = mintDshSession();
        writeResponse(res, 303, {
          'Location': '/',
          'Set-Cookie': `${cookieName}=${value}; Max-Age=${SESSION_MAX_AGE}; Path=/; HttpOnly; SameSite=Strict`,
          'Content-Length': '0',
          'Cache-Control': 'no-store',
        }, Buffer.alloc(0));
        return;
      }
      if (!dshAuthorized(req)) {
        writeJson(res, 401, { error: { code: 'unauthorized', message: 'Authentication required.' } });
        return;
      }
      if (rawPath === '/' && req.method === 'GET') {
        writeBytes(res, 200, 'text/html; charset=utf-8', bootHtml, {
          'Content-Security-Policy': "default-src 'none'; script-src 'unsafe-inline'",
          'Referrer-Policy': 'no-referrer',
        });
        return;
      }
      if (!rawPath.startsWith('/api/')) {
        writeJson(res, 404, { error: { code: 'not_found', message: 'Not found.' } });
        return;
      }
      if (req.method !== 'POST') {
        writeJson(res, 405, { error: { code: 'method_not_allowed', message: 'Use POST for RPC.' } }, { Allow: 'POST' });
        return;
      }
      const endpoint = rawPath.slice('/api/'.length);
      if (!endpoint || endpoint.length > MAX_ENDPOINT_LENGTH || !ENDPOINT_PATTERN.test(endpoint)) {
        writeJson(res, 404, { error: { code: 'not_found', message: 'Not found.' } });
        return;
      }
      const upload = endpoint === 'session/uploadFileBinary';
      if (upload && req.headers['content-type']?.split(';', 1)[0].trim().toLowerCase() !== 'application/octet-stream') {
        writeText(res, 415, 'Expected an octet stream.');
        return;
      }
      if (!upload && !isJsonContentType(req)) {
        writeText(res, 415, 'Content-Type must be application/json.');
        return;
      }
      let raw;
      try {
        raw = await readBody(req, MAX_HTTP_BODY_BYTES);
      } catch (error) {
        if (error?.code === 'TOO_LARGE') {
          writeText(res, 413, 'Request body too large.', { Connection: 'close' }, () => {
            try { if (!req.complete) req.socket?.destroy(); } catch { /* ignore */ }
          });
          return;
        }
        return;
      }
      if (upload) {
        const sessionId = oneQueryValue(url, 'sessionId');
        const name = oneQueryValue(url, 'name');
        const mediaType = oneQueryValue(url, 'mediaType');
        if (!sessionId || ['name','mediaType'].some(k => url.searchParams.getAll(k).length > 1)) {
          writeText(res, 400, 'Invalid upload parameters.');
          return;
        }
        const payload = { sessionId, ...(name === null ? {} : { name }), ...(mediaType === null ? {} : { mediaType }), data: raw.toString('base64') };
        const result = await dispatch('remoteUploads/upload', { args: { endpoint: mediaType === null ? 'file' : 'image', payload } }, context.controller.signal);
        if (context.controller.signal.aborted || res.destroyed) return;
        if (result?.ok && result.value?.status === 200 && typeof result.value.json?.ok === 'boolean') {
          writeJson(res, 200, result.value.json);
        } else {
          writeJson(res, 200, {ok:false,error:{code:'upload/failed',message:'Upload failed.',details:{}}});
        }
        return;
      }
      let message;
      try { message = JSON.parse(raw.toString('utf8')); } catch {
        writeText(res, 400, 'Invalid JSON body.');
        return;
      }
      let badRequest = null;
      if (!isPlainObject(message) || message.type !== 'client-request') badRequest = 'Invalid client-request message.';
      else if (typeof message.rpcId !== 'string' || message.rpcId.length === 0 || message.rpcId.length > MAX_RPC_ID_LENGTH) badRequest = 'Invalid RPC id.';
      else if (typeof message.method !== 'string' || message.method.length === 0) badRequest = 'Invalid RPC method.';
      else if (message.method !== endpoint) badRequest = 'RPC method does not match endpoint.';
      else if (!isPlainObject(message.payload)) badRequest = 'Invalid RPC payload.';
      if (badRequest) {
        writeJson(res, 200, {
          type: 'server-response',
          rpcId: 'invalid-request',
          result: { ok: false, error: { code: 'gateway/bad-request', message: badRequest, details: {} } },
        });
        return;
      }

      let result;
      try {
        result = await dispatch(endpoint, message.payload, context.controller.signal);
      } catch {
        if (context.controller.signal.aborted || res.destroyed) return;
        result = { ok: false, error: { code: 'internal_error', message: 'Remote request failed.', details: {} } };
      }
      if (context.controller.signal.aborted || res.destroyed || res.writableEnded) return;
      const envelope = { type: 'server-response', rpcId: message.rpcId, result: dispatchResult(result) };
      let text;
      try { text = JSON.stringify(envelope); } catch {
        writeText(res, 500, 'Remote response could not be serialized.');
        return;
      }
      if (Buffer.byteLength(text, 'utf8') > MAX_JSON_RESPONSE_BYTES) {
        writeText(res, 502, 'Remote response is too large.');
        return;
      }
      writeBytes(res, 200, 'application/json; charset=utf-8', text);
    } catch {
      if (!context.controller.signal.aborted) {
        writeText(res, 500, 'Internal bridge error.');
      }
    } finally {
      context.release();
    }
  };

  const onAgentsUpgrade = (req, socket) => {
    socket.on('error', () => {});
    rejectUpgrade(socket, 404, 'Not found.');
  };

  const ensureWss = () => {
    if (wss || wssUnavailable) return wss || null;
    let Server = WebSocketServer;
    if (typeof Server !== 'function') {
      try {
        const require = createRequire(import.meta.url);
        const module = require('ws');
        Server = module?.WebSocketServer ?? module;
      } catch {
        Server = null;
      }
    }
    if (typeof Server !== 'function') {
      wssUnavailable = true;
      return null;
    }
    try {
      wss = new Server({
        noServer: true,
        clientTracking: false,
        // Go's WebSocket reader decodes complete messages in order. Shorten
        // the time a large snapshot occupies that single ordered channel.
        // No compression for small deltas and no dictionary shared across
        // messages or peers. Plain WebSocket remains valid without an offer.
        perMessageDeflate: {
          clientNoContextTakeover: true, serverNoContextTakeover: true,
          threshold: 16 * 1024, zlibDeflateOptions: { level: 1 }
        },
        maxPayload: MAX_WS_INBOUND_BYTES,
      });
      if (typeof wss.on === 'function') wss.on('error', () => {});
      return wss;
    } catch {
      wssUnavailable = true;
      wss = undefined;
      return null;
    }
  };

  const closeWs = (ws, code, reason) => {
    try {
      if (typeof ws.close === 'function') ws.close(code, reason);
      else if (typeof ws.terminate === 'function') ws.terminate();
    } catch { /* already gone */ }
  };
  const terminateWs = ws => {
    try {
      if (typeof ws.terminate === 'function') ws.terminate();
      else closeWs(ws, 1001, 'Bridge closed');
    } catch { /* already gone */ }
  };

  const onMuxConnection = ws => {
    if (closed) {
      try { terminateWs(ws); } catch { /* ignore */ }
      return;
    }
    muxClients.add(ws);
    if (typeof ws.on !== 'function') {
      muxClients.delete(ws);
      terminateWs(ws);
      return;
    }
    const streams = new Map();
    const bulk = bulkLane();
    // One coarse sample per active socket per 10 s, no timer or payload log.
    // sendMs ends at the socket callback, not at delivery to the phone's UI.
    let lastReport = -Infinity, frameBytes = 0, maxSendMs = 0, chunks = 0, live = false;
    function observe(entry, item, sent, start) {
      if (!options.onTraffic || !sent.ok) return;
      const now = performance.now();
      frameBytes = Math.max(frameBytes, sent.bytes);
      maxSendMs = Math.max(maxSendMs, Math.round(now - start));
      if (entry.endpoint !== 'session/follow') return;
      live ||= entry.payload?.args?.request?.assistantStream === true;
      if (item?.type === 'assistant-stream' && item.frame?.type === 'chunk') chunks++;
      if (now - lastReport < 10000) return;
      lastReport = now;
      const deflate = ws.extensions?.includes('permessage-deflate') === true;
      try { options.onTraffic({ deflate, live, frameBytes, maxSendMs, chunks }); } catch { /* stats are optional */ }
      frameBytes = maxSendMs = chunks = 0;
      live = false;
    }
    let attached = true;
    let closing = false;

    const releaseUplink = entry => {
      try { entry.uplink.end(); } catch { /* ignore */ }
    };
    const discardUplink = entry => {
      try { entry.uplink.discard(); } catch { /* ignore */ }
    };

    const rememberReturn = entry => {
      if (entry.returnCalled) return;
      entry.returnCalled = true;
      if (!entry.iterator) return;
      try {
        const result = entry.iterator.return?.();
        if (result && typeof result.then === 'function') result.catch(() => {});
      } catch { /* provider cleanup must not break the mux */ }
    };

    const stopAll = () => {
      for (const entry of [...streams.values()]) {
        if (entry.finished) continue;
        entry.finished = true;
        streams.delete(entry.id);
        discardUplink(entry);
        if (!entry.controller.signal.aborted) safeAbort(entry.controller);
        rememberReturn(entry);
      }
    };

    const cleanup = () => {
      if (!attached) return;
      attached = false;
      closing = true;
      stopAll();
      streams.clear();
      muxClients.delete(ws);
    };

    const protocolError = () => {
      if (closing) return;
      closing = true;
      stopAll();
      closeWs(ws, 4002, 'invalid Remote stream frame');
    };

    const pump = async entry => {
      let iterator = null;
      let completed = false;
      try {
        const opening = Promise.resolve().then(() => openStream(entry.endpoint, entry.payload, entry.uplink.iterable, entry.controller.signal));
        const iterable = await raceSignal(opening, entry.controller.signal, closeLateIterable);
        if (entry.finished) {
          closeLateIterable(iterable);
          return;
        }
        if (!iterable || typeof iterable[Symbol.asyncIterator] !== 'function') {
          throw new Error('openStream did not return an AsyncIterable.');
        }
        iterator = iterable[Symbol.asyncIterator]();
        entry.iterator = iterator;
        if (entry.finished) {
          rememberReturn(entry);
          return;
        }
        for (;;) {
          const step = await raceSignal(iterator.next(), entry.controller.signal);
          if (entry.finished) return;
          if (!step || typeof step !== 'object') throw new Error('Invalid stream step.');
          if (step.done) {
            completed = true;
            break;
          }
          const start = performance.now();
          const sent = await sendWsJson(ws, { type: 'item', streamId: entry.id, value: step.value }, bulk, entry.controller.signal);
          observe(entry, step.value, sent, start);
          if (!sent.ok) {
            if (sent.full) throw Object.assign(new Error('Remote stream backlog is full.'), { code: 'RESOURCE_EXHAUSTED' });
            if (sent.oversized) {
              throw Object.assign(new Error('Remote stream item is too large.'), { code: 'RESOURCE_EXHAUSTED' });
            }
            if (sent.serialization) throw new Error('Unable to serialize stream item.');
            return;
          }
        }
        if (entry.finished || closing) return;
        entry.finished = true;
        streams.delete(entry.id);
        discardUplink(entry);
        await sendWsJson(ws, { type: 'end', streamId: entry.id });
      } catch (error) {
        if (entry.finished || closing || ws.readyState !== 1) return;
        entry.finished = true;
        streams.delete(entry.id);
        discardUplink(entry);
        await sendWsJson(ws, errorFrame(entry.id, error));
      } finally {
        if (!entry.finished) {
          entry.finished = true;
          streams.delete(entry.id);
          discardUplink(entry);
        }
        if (!completed) rememberReturn(entry);
        if (!completed && !entry.controller.signal.aborted) safeAbort(entry.controller);
      }
    };

    const openStreamEntry = frame => {
      const streamId = frame.streamId;
      if (typeof streamId !== 'string' || streamId.length === 0 || streamId.length > 128) {
        protocolError();
        return;
      }
      if (streams.has(streamId)) {
        protocolError();
        return;
      }
      if (typeof frame.endpoint !== 'string' || frame.endpoint.length === 0 || frame.endpoint.length > MAX_ENDPOINT_LENGTH || !ENDPOINT_PATTERN.test(frame.endpoint)) {
        protocolError();
        return;
      }
      let payload = frame.payload;
      if (payload === undefined) payload = { args: {} };
      if (!isPlainObject(payload)) {
        protocolError();
        return;
      }
      if (streams.size >= MAX_MUX_STREAMS) {
        void sendWsJson(ws, {
          type: 'error',
          streamId,
          error: { code: 'RESOURCE_EXHAUSTED', message: 'Too many open streams.', details: {} },
        });
        return;
      }
      const entry = {
        id: streamId,
        endpoint: frame.endpoint,
        payload,
        controller: new AbortController(),
        uplink: makeUplink(MAX_UPLINK_ITEMS, MAX_UPLINK_BYTES),
        finished: false,
        iterator: null,
        returnCalled: false,
      };
      streams.set(streamId, entry);
      void pump(entry).catch(() => {});
    };

    const onMessage = (data, isBinary) => {
      if (closing) return;
      if (isBinary === true) {
        protocolError();
        return;
      }
      let text;
      try {
        if (typeof data === 'string') text = data;
        else if (Buffer.isBuffer(data)) text = data.toString('utf8');
        else if (Array.isArray(data)) text = Buffer.concat(data).toString('utf8');
        else if (data instanceof ArrayBuffer) text = Buffer.from(data).toString('utf8');
        else text = String(data);
      } catch {
        protocolError();
        return;
      }
      let frame;
      try { frame = JSON.parse(text); } catch {
        protocolError();
        return;
      }
      if (!isPlainObject(frame) || typeof frame.type !== 'string') {
        protocolError();
        return;
      }
      if (frame.type === 'open') {
        openStreamEntry(frame);
        return;
      }
      if (frame.type !== 'item' && frame.type !== 'end' && frame.type !== 'cancel') {
        protocolError();
        return;
      }
      if (typeof frame.streamId !== 'string' || frame.streamId.length === 0) {
        protocolError();
        return;
      }
      const entry = streams.get(frame.streamId);
      if (frame.type === 'item') {
        if (!entry || entry.finished) return;
        if (!Object.prototype.hasOwnProperty.call(frame, 'value')) {
          protocolError();
          return;
        }
        const size = frameSize(frame.value);
        if (size === null) {
          protocolError();
          return;
        }
        const pushed = entry.uplink.push(frame.value, size);
        if (pushed === 'full') {
          entry.finished = true;
          streams.delete(entry.id);
          discardUplink(entry);
          if (!entry.controller.signal.aborted) safeAbort(entry.controller);
          rememberReturn(entry);
          void sendWsJson(ws, {
            type: 'error',
            streamId: entry.id,
            error: { code: 'RESOURCE_EXHAUSTED', message: 'Uplink buffer limit exceeded.', details: {} },
          });
        }
        return;
      }
      if (frame.type === 'end') {
        if (entry && !entry.finished) releaseUplink(entry);
        return;
      }
      // cancel
      if (entry && !entry.finished) {
        entry.finished = true;
        streams.delete(entry.id);
        discardUplink(entry);
        if (!entry.controller.signal.aborted) safeAbort(entry.controller);
        rememberReturn(entry);
      }
    };

    ws.on('message', (data, isBinary) => {
      try { onMessage(data, isBinary); } catch { protocolError(); }
    });
    ws.on('close', cleanup);
    ws.on('error', () => {
      cleanup();
      terminateWs(ws);
    });
    if (closed) {
      cleanup();
      terminateWs(ws);
    }
  };

  const onDshUpgrade = (req, socket, head) => {
    if (typeof socket.on === 'function') socket.on('error', () => {});
    if (closed) {
      rejectUpgrade(socket, 503, 'Bridge is closed.');
      return;
    }
    const target = parseTarget(req, `http://${DSH_HOST}`);
    if (!target) {
      rejectUpgrade(socket, 400, 'Invalid request URL.');
      return;
    }
    if (!hasDshHost(req)) {
      rejectUpgrade(socket, 403, 'Unexpected Host header.');
      return;
    }
    if (!dshOriginAllowed(req)) {
      rejectUpgrade(socket, 403, 'Origin is not allowed.');
      return;
    }
    if (target.rawPath !== DSH_WS_PATH) {
      rejectUpgrade(socket, 404, 'Not found.');
      return;
    }
    if (req.method !== 'GET') {
      rejectUpgrade(socket, 405, 'Method not allowed.');
      return;
    }
    if (!dshAuthorized(req)) {
      rejectUpgrade(socket, 401, 'Authentication required.');
      return;
    }
    const server = ensureWss();
    if (!server) {
      rejectUpgrade(socket, 503, 'WebSocket service unavailable.');
      return;
    }
    try {
      server.handleUpgrade(req, socket, head, ws => {
        try { onMuxConnection(ws); } catch {
          terminateWs(ws);
        }
      });
    } catch {
      rejectUpgrade(socket, 400, 'WebSocket upgrade failed.');
    }
  };

  const makeServer = handler => {
    const server = http.createServer(handler);
    server.on('clientError', (error, socket) => {
      try {
        if (socket.writable && !socket.destroyed) {
          socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
        } else {
          socket.destroy();
        }
      } catch { /* already gone */ }
    });
    server.on('error', () => {});
    return server;
  };
  const agentsServer = makeServer((req, res) => { void agentsHandler(req, res); });
  const dshServer = makeServer((req, res) => { void dshHandler(req, res); });
  agentsServer.on('upgrade', onAgentsUpgrade);
  dshServer.on('upgrade', onDshUpgrade);

  return {
    accept(service, duplex) {
      if (!duplex || typeof duplex.on !== 'function' || typeof duplex.write !== 'function' || typeof duplex.destroy !== 'function') {
        throw new TypeError('duplex must be a Node Duplex stream');
      }
      if (accepted.has(duplex)) return;
      if (closed) {
        try { duplex.destroy(); } catch { /* ignore */ }
        return;
      }
      if (service !== 'agents' && service !== 'dsh') {
        try { duplex.destroy(); } catch { /* ignore */ }
        return;
      }
      accepted.add(duplex);
      augmentDuplex(duplex);
      const onError = () => {
        try { if (!duplex.destroyed) duplex.destroy(); } catch { /* ignore */ }
      };
      duplex.on('error', onError);
      const onClose = () => {
        connections.delete(duplex);
        duplex.off('error', onError);
      };
      duplex.once('close', onClose);
      connections.add(duplex);
      try {
        (service === 'agents' ? agentsServer : dshServer).emit('connection', duplex);
      } catch {
        connections.delete(duplex);
        try { duplex.destroy(); } catch { /* ignore */ }
      }
    },

    close() {
      if (closed) return;
      closed = true;
      for (const controller of [...controllers]) safeAbort(controller);
      controllers.clear();
      for (const ws of [...muxClients]) {
        try { terminateWs(ws); } catch { /* ignore */ }
      }
      for (const duplex of [...connections]) {
        try { if (!duplex.destroyed) duplex.destroy(); } catch { /* ignore */ }
      }
      connections.clear();
      dshSessions.clear();
      if (wss) {
        try { wss.close(); } catch { /* ignore */ }
      }
      for (const server of [agentsServer, dshServer]) {
        try { server.close(() => {}); } catch { /* not listening; nothing to release */ }
      }
    },
  };
}
