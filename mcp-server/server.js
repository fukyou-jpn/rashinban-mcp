/**
 * Rashinban for AI - MCPサーバー (Phase 5: マルチエージェント対応)
 *
 * 構成:
 *   - MCP側: Streamable HTTP (http://127.0.0.1:3766/mcp)
 *     複数のAIエージェントが同時接続できる。セッションごとに
 *     McpServerインスタンス・DOM変化キュー・既定agent_idを分離する。
 *   - Chrome拡張側: WebSocket (ws://127.0.0.1:3765) — 従来どおり
 *
 * セキュリティ:
 *   拡張側3層: localhost限定バインド / 拡張ID検証 / トークン認証
 *   MCP側: localhost限定バインド + DNSリバインディング保護（Hostヘッダ検証）
 */

import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { isInitializeRequest } from '@modelcontextprotocol/sdk/types.js';
import { createServer } from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import { randomUUID } from 'crypto';
import { existsSync, readFileSync, unlinkSync, writeFileSync } from 'fs';
import { dirname, join } from 'path';
import { z } from 'zod';
import { CONFIG_PATH, loadConfig, saveConfig } from './config.js';

const WS_PORT = 3765;
const HTTP_PORT = 3766;
const MCP_PATH = '/mcp';
const REQUEST_TIMEOUT_MS = 10_000;
const PING_INTERVAL_MS = 20_000;
const AUTH_TIMEOUT_MS = 5_000; // register が来るまでの猶予
const DOM_QUEUE_MAX = 200; // セッションごとのDOM変化キュー上限（超過分は古い方から破棄）
const SESSION_IDLE_TIMEOUT_MS = 60 * 60_000; // 無通信セッションの失効（クライアントは404を受けて再初期化する）
const SESSION_SWEEP_INTERVAL_MS = 10 * 60_000;
const BODY_LIMIT_BYTES = 4 * 1024 * 1024;
const MICHISHIRUBE_PATH = join(dirname(CONFIG_PATH), 'michishirube.json');

// -------------------------------------------------------
// 設定読み込み（起動時）
// -------------------------------------------------------

// config.json を削除すると認証トークンと承認済み拡張IDが両方リセットされる。
// トークンのみ変えたい場合は config.json の "token" フィールドだけ書き換えること。
const config = loadConfig();

log('=== セキュリティ設定 ===');
log(`認証トークン: ${config.token}`);
log(`承認済み拡張ID: ${config.allowedExtensionIds.length > 0 ? config.allowedExtensionIds.join(', ') : '（初回接続で自動登録）'}`);
log('=======================');

// -------------------------------------------------------
// 道標 v0.2（エージェント別ストア）
//
// ファイル形式: { schema_version: 'store-1', agents: { <agent_id>: 道標 } }
// 旧形式（直近1件のみ）は読み込み時に agents.default へ自動移行する。
// -------------------------------------------------------

function normalizeMichishirube(input = {}) {
  return {
    schema_version: '0.2',
    env: {
      url: input.env?.url ?? '',
      title: input.env?.title ?? '',
      active_file: input.env?.active_file ?? '',
      captured_at: input.env?.captured_at ?? new Date().toISOString(),
      tab_id: input.env?.tab_id ?? '',
      service: input.env?.service ?? '',
      unobserved: Array.isArray(input.env?.unobserved) ? input.env.unobserved : [],
    },
    agent: {
      goal: input.agent?.goal ?? '',
      status: input.agent?.status ?? '',
      next: input.agent?.next ?? '',
      pending: Array.isArray(input.agent?.pending) ? input.agent.pending : [],
      notes: input.agent?.notes ?? '',
    },
    fallback: input.fallback ?? '',
  };
}

function loadMichishirubeStore() {
  if (!existsSync(MICHISHIRUBE_PATH)) return { schema_version: 'store-1', agents: {} };
  let parsed;
  try {
    parsed = JSON.parse(readFileSync(MICHISHIRUBE_PATH, 'utf-8'));
  } catch {
    throw new Error(`道標ファイルの読み込みに失敗しました: ${MICHISHIRUBE_PATH}`);
  }
  if (parsed && typeof parsed.agents === 'object' && parsed.agents !== null) return parsed;
  // 旧形式（単一の道標オブジェクト）→ default キーへ移行
  if (parsed && parsed.schema_version) {
    return { schema_version: 'store-1', agents: { default: parsed } };
  }
  return { schema_version: 'store-1', agents: {} };
}

function saveMichishirubeStore(store) {
  writeFileSync(MICHISHIRUBE_PATH, JSON.stringify(store, null, 2) + '\n', 'utf-8');
}

function saveMichishirube(agentId, input) {
  const store = loadMichishirubeStore();
  const data = { ...normalizeMichishirube(input), agent_id: agentId, saved_at: new Date().toISOString() };
  store.agents[agentId] = data;
  saveMichishirubeStore(store);
  return data;
}

function getMichishirube(agentId) {
  return loadMichishirubeStore().agents[agentId] ?? null;
}

function listMichishirube() {
  const store = loadMichishirubeStore();
  return Object.entries(store.agents).map(([agentId, m]) => ({
    agent_id: agentId,
    saved_at: m.saved_at ?? '',
    goal: m.agent?.goal ?? '',
    status: m.agent?.status ?? '',
  }));
}

function clearMichishirube(agentId, all) {
  if (all) {
    if (existsSync(MICHISHIRUBE_PATH)) unlinkSync(MICHISHIRUBE_PATH);
    return;
  }
  const store = loadMichishirubeStore();
  delete store.agents[agentId];
  saveMichishirubeStore(store);
}

// -------------------------------------------------------
// WebSocket サーバー（Chrome拡張側・従来どおり）
// -------------------------------------------------------

const clients = new Map(); // clientId → { ws, url, title, lastSeen, extensionId }
const pending = new Map(); // requestId → { resolve, reject, timer }

const wss = new WebSocketServer({ host: '127.0.0.1', port: WS_PORT });

wss.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    log(`ポート${WS_PORT}が使用中です。旧バージョンのサーバーが起動したままになっていないか確認してください。`);
    process.exit(1);
  }
  log(`WebSocketサーバーエラー: ${err.message}`);
});

wss.on('connection', (ws) => {
  const clientId = randomUUID();
  let authenticated = false;

  // --- 認証タイムアウト: register が来なければ切断 ---
  const authTimer = setTimeout(() => {
    if (!authenticated) {
      log(`認証タイムアウト: clientId=${clientId}`);
      ws.close();
    }
  }, AUTH_TIMEOUT_MS);

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    // --- register: 認証チェック ---
    if (msg.type === 'register') {
      clearTimeout(authTimer);

      // 層3: トークン照合
      if (msg.token !== config.token) {
        log(`トークン不一致で接続拒否: extensionId=${msg.extensionId}`);
        ws.send(JSON.stringify({ type: 'auth_error', reason: 'invalid_token' }));
        ws.close();
        return;
      }

      // 層2: 拡張 ID 照合（初回は自動承認）
      const extId = msg.extensionId ?? 'unknown';
      if (config.allowedExtensionIds.length === 0) {
        config.allowedExtensionIds.push(extId);
        saveConfig(config);
        log(`拡張 ID を自動承認・保存: ${extId}`);
      } else if (!config.allowedExtensionIds.includes(extId)) {
        log(`未承認の拡張 ID で接続拒否: ${extId}`);
        ws.send(JSON.stringify({ type: 'auth_error', reason: 'unauthorized_extension' }));
        ws.close();
        return;
      }

      authenticated = true;
      clients.set(clientId, { ws, url: msg.url, title: msg.title, lastSeen: Date.now(), extensionId: extId });
      ws.send(JSON.stringify({ type: 'auth_ok' }));
      log(`認証成功: ${extId} → ${msg.url}`);
      return;
    }

    // 未認証のメッセージは無視
    if (!authenticated) return;

    switch (msg.type) {
      case 'dom_changed':
        fanOutDomChange({
          url: msg.url,
          addedElements: msg.addedElements ?? [],
          receivedAt: new Date().toISOString(),
        });
        log(`DOM変化を受信: ${msg.addedElements?.length ?? 0}個の新要素 (${msg.url}) → ${sessions.size}セッションへ配信`);
        break;

      case 'elements_response': {
        const req = pending.get(msg.requestId);
        if (req) {
          clearTimeout(req.timer);
          pending.delete(msg.requestId);
          req.resolve({ url: msg.url, elements: msg.data });
        }
        break;
      }

      case 'pong': {
        const c = clients.get(clientId);
        if (c) c.lastSeen = Date.now();
        break;
      }
    }
  });

  ws.on('close', () => {
    clearTimeout(authTimer);
    clients.delete(clientId);
    if (authenticated) log(`切断: clientId=${clientId}`);
  });

  ws.on('error', () => {});
});

setInterval(() => {
  const threshold = Date.now() - PING_INTERVAL_MS * 2;
  for (const [id, client] of clients) {
    if (client.ws.readyState !== WebSocket.OPEN) { clients.delete(id); continue; }
    if (client.lastSeen < threshold) { clients.delete(id); client.ws.terminate(); continue; }
    client.ws.send(JSON.stringify({ type: 'ping' }));
  }
}, PING_INTERVAL_MS);

log(`WebSocketサーバー起動: ws://127.0.0.1:${WS_PORT}`);

// -------------------------------------------------------
// ユーティリティ
// -------------------------------------------------------

function getActiveClient() {
  let latest = null;
  for (const [, c] of clients) {
    if (c.ws.readyState !== WebSocket.OPEN) continue;
    if (!latest || c.lastSeen > latest.lastSeen) latest = c;
  }
  return latest;
}

function requestElements(client) {
  return new Promise((resolve, reject) => {
    const requestId = randomUUID();
    const timer = setTimeout(() => {
      pending.delete(requestId);
      reject(new Error('タイムアウト（10秒）: 拡張機能から応答がありませんでした'));
    }, REQUEST_TIMEOUT_MS);
    pending.set(requestId, { resolve, reject, timer });
    client.ws.send(JSON.stringify({ type: 'extract_request', requestId }));
  });
}

function log(msg) {
  process.stderr.write(`[Rashinban] ${msg}\n`);
}

function errorContent(msg) {
  return { content: [{ type: 'text', text: `エラー: ${msg}` }], isError: true };
}

function jsonContent(data) {
  return { content: [{ type: 'text', text: JSON.stringify(data, null, 2) }] };
}

// -------------------------------------------------------
// MCPセッション管理
// -------------------------------------------------------

const sessions = new Map(); // sessionId → { transport, server, domQueue, dropped, agentId, lastActivity }

// 切断通知なしに消えたクライアントのセッションが溜まり続けるのを防ぐ。
// 失効したセッションのクライアントは 404 を受け、MCP仕様に従い自動で再初期化する。
setInterval(() => {
  const threshold = Date.now() - SESSION_IDLE_TIMEOUT_MS;
  for (const [sid, s] of sessions) {
    if (s.lastActivity < threshold) {
      log(`アイドルセッションを失効: ${sid}`);
      try { s.transport.close(); } catch { sessions.delete(sid); }
    }
  }
}, SESSION_SWEEP_INTERVAL_MS).unref();

function fanOutDomChange(change) {
  for (const [, s] of sessions) {
    s.domQueue.push(change);
    if (s.domQueue.length > DOM_QUEUE_MAX) {
      s.dropped += s.domQueue.length - DOM_QUEUE_MAX;
      s.domQueue.splice(0, s.domQueue.length - DOM_QUEUE_MAX);
    }
  }
}

const agentIdSchema = z.string().min(1).max(100).optional()
  .describe('道標の保存先を分けるエージェント識別子。省略時はこのセッション固有のIDを使う。複数エージェント間で引き継ぐ場合は明示的に指定を推奨。');

/**
 * セッションごとに McpServer を生成する。
 * ツールは ctx（セッション文脈）を閉じ込めるため、DOM変化キュー・既定agent_idが
 * セッション間で混ざらない。
 */
function buildSessionServer(ctx) {
  const server = new McpServer({ name: 'ai-ui-bridge', version: '0.5.0' });

  server.tool(
    'get_ui_elements',
    '現在ブラウザで開いているページの操作可能UI要素（CSSセレクタ・座標・状態）を取得する。clientId指定で特定タブを対象にできる（一覧は list_connected_tabs）。',
    {
      clientId: z.string().optional().describe('対象タブのclientId。省略時は最後に応答したタブ。'),
    },
    async ({ clientId }) => {
      let client;
      if (clientId) {
        client = clients.get(clientId);
        if (!client || client.ws.readyState !== WebSocket.OPEN) {
          return errorContent(`指定されたclientIdのタブが見つかりません: ${clientId}。list_connected_tabs で現在の一覧を確認してください。`);
        }
      } else {
        client = getActiveClient();
        if (!client) return errorContent('Chrome拡張機能が未接続です。拡張機能を有効にし、ページを開いてください。');
      }
      try {
        const { url, elements } = await requestElements(client);
        return { content: [{ type: 'text', text: JSON.stringify({ url, elementCount: elements.length, elements }, null, 2) }] };
      } catch (err) {
        return errorContent(err.message);
      }
    }
  );

  server.tool(
    'list_connected_tabs',
    '現在MCPサーバーに接続しているブラウザタブの一覧を返す',
    {},
    async () => {
      const tabs = [];
      for (const [id, c] of clients) {
        if (c.ws.readyState === WebSocket.OPEN) tabs.push({ clientId: id, url: c.url, title: c.title });
      }
      return { content: [{ type: 'text', text: JSON.stringify({ connectedTabs: tabs.length, tabs }, null, 2) }] };
    }
  );

  server.tool(
    'get_dom_changes',
    'ページの動的な変化（新しいUI要素の出現）を取得する。変化は接続中の全セッションに複製配信され、取得すると自分のセッションのキューだけが消費される。',
    {},
    async () => {
      if (ctx.domQueue.length === 0) {
        return jsonContent({ message: 'DOM変化はまだ検知されていません', changes: [] });
      }
      const changes = ctx.domQueue.splice(0, ctx.domQueue.length);
      const dropped = ctx.dropped;
      ctx.dropped = 0;
      return jsonContent({ changeCount: changes.length, ...(dropped > 0 ? { droppedCount: dropped, note: 'キュー上限超過により古い変化を破棄しました' } : {}), changes });
    }
  );

  server.tool(
    'save_michishirube',
    '道標 v0.2 をエージェント別にローカルJSONへ保存する。未観測項目は推測で埋めず、空欄にして env.unobserved に入れる。',
    {
      agent_id: agentIdSchema,
      env: z.object({
        url: z.string().optional(),
        title: z.string().optional(),
        active_file: z.string().optional(),
        captured_at: z.string().optional(),
        tab_id: z.string().optional(),
        service: z.string().optional(),
        unobserved: z.array(z.string()).optional(),
      }).optional(),
      agent: z.object({
        goal: z.string().optional(),
        status: z.string().optional(),
        next: z.string().optional(),
        pending: z.array(z.string()).optional(),
        notes: z.string().optional(),
      }).optional(),
      fallback: z.string().optional(),
    },
    async (input) => {
      try {
        const agentId = input.agent_id ?? ctx.agentId;
        const data = saveMichishirube(agentId, input);
        return jsonContent({ saved: true, agent_id: agentId, path: MICHISHIRUBE_PATH, michishirube: data });
      } catch (err) {
        return errorContent(err.message);
      }
    }
  );

  server.tool(
    'get_latest_michishirube',
    '保存されている道標 v0.2 を取得する。agent_id省略時は自分のセッションの道標。他エージェントの道標を引き継ぐ場合は agent_id を指定する（一覧は list_michishirube）。',
    { agent_id: agentIdSchema },
    async ({ agent_id }) => {
      try {
        const agentId = agent_id ?? ctx.agentId;
        const data = getMichishirube(agentId);
        if (!data) {
          const others = listMichishirube();
          return jsonContent({
            found: false,
            agent_id: agentId,
            message: `agent_id「${agentId}」の道標はありません`,
            ...(others.length > 0 ? { available_agents: others } : {}),
          });
        }
        return jsonContent({ found: true, agent_id: agentId, michishirube: data });
      } catch (err) {
        return errorContent(err.message);
      }
    }
  );

  server.tool(
    'list_michishirube',
    '保存されている道標の一覧（agent_id・保存日時・goal・status）を返す',
    {},
    async () => {
      try {
        const agents = listMichishirube();
        return jsonContent({ count: agents.length, agents });
      } catch (err) {
        return errorContent(err.message);
      }
    }
  );

  server.tool(
    'clear_michishirube',
    '道標をクリアする。agent_id省略時は自分のセッションの道標のみ。all=true で全エージェント分を削除する。',
    {
      agent_id: agentIdSchema,
      all: z.boolean().optional().describe('trueなら全エージェントの道標を削除'),
    },
    async ({ agent_id, all }) => {
      try {
        const agentId = agent_id ?? ctx.agentId;
        clearMichishirube(agentId, all === true);
        return jsonContent({ cleared: true, ...(all === true ? { all: true } : { agent_id: agentId }) });
      } catch (err) {
        return errorContent(err.message);
      }
    }
  );

  return server;
}

// -------------------------------------------------------
// Streamable HTTP エンドポイント
// -------------------------------------------------------

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > BODY_LIMIT_BYTES) {
        reject(new Error('リクエストボディが大きすぎます'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (chunks.length === 0) { resolve(undefined); return; }
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf-8')));
      } catch {
        reject(new Error('JSONの解析に失敗しました'));
      }
    });
    req.on('error', reject);
  });
}

function jsonRpcError(res, status, code, message) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ jsonrpc: '2.0', error: { code, message }, id: null }));
}

async function createSession(req, res, body) {
  const ctx = { transport: null, server: null, domQueue: [], dropped: 0, agentId: null, lastActivity: Date.now() };

  const transport = new StreamableHTTPServerTransport({
    sessionIdGenerator: () => randomUUID(),
    onsessioninitialized: (sessionId) => {
      ctx.agentId = `session-${sessionId.slice(0, 8)}`;
      sessions.set(sessionId, ctx);
      log(`MCPセッション開始: ${sessionId}（接続中: ${sessions.size}）`);
    },
    // localhostバインド済みだが、ブラウザ経由のDNSリバインディング対策としてHostも検証する
    enableDnsRebindingProtection: true,
    allowedHosts: ['127.0.0.1', 'localhost', `127.0.0.1:${HTTP_PORT}`, `localhost:${HTTP_PORT}`],
  });
  ctx.transport = transport;

  transport.onclose = () => {
    const sid = transport.sessionId;
    if (sid && sessions.has(sid)) {
      sessions.delete(sid);
      log(`MCPセッション終了: ${sid}（接続中: ${sessions.size}）`);
    }
  };

  ctx.server = buildSessionServer(ctx);
  await ctx.server.connect(transport);
  await transport.handleRequest(req, res, body);
}

const httpServer = createServer(async (req, res) => {
  let pathname;
  try {
    pathname = new URL(req.url, `http://${req.headers.host ?? `127.0.0.1:${HTTP_PORT}`}`).pathname;
  } catch {
    jsonRpcError(res, 400, -32000, 'Bad Request');
    return;
  }
  if (pathname !== MCP_PATH) {
    jsonRpcError(res, 404, -32000, 'Not Found');
    return;
  }

  try {
    const sessionId = req.headers['mcp-session-id'];

    if (req.method === 'POST') {
      const body = await readJsonBody(req);
      if (sessionId) {
        const session = sessions.get(sessionId);
        if (!session) {
          jsonRpcError(res, 404, -32001, 'Session not found');
          return;
        }
        session.lastActivity = Date.now();
        await session.transport.handleRequest(req, res, body);
      } else if (isInitializeRequest(body)) {
        await createSession(req, res, body);
      } else {
        jsonRpcError(res, 400, -32000, 'Bad Request: initialize リクエスト以外には Mcp-Session-Id ヘッダが必要です');
      }
      return;
    }

    if (req.method === 'GET' || req.method === 'DELETE') {
      const session = sessionId ? sessions.get(sessionId) : undefined;
      if (!session) {
        jsonRpcError(res, 404, -32001, 'Session not found');
        return;
      }
      session.lastActivity = Date.now();
      await session.transport.handleRequest(req, res);
      return;
    }

    res.writeHead(405, { Allow: 'GET, POST, DELETE' });
    res.end();
  } catch (err) {
    log(`HTTPリクエスト処理エラー: ${err.message}`);
    if (!res.headersSent) jsonRpcError(res, 500, -32603, 'Internal server error');
  }
});

httpServer.listen(HTTP_PORT, '127.0.0.1', () => {
  log(`MCPサーバー起動: http://127.0.0.1:${HTTP_PORT}${MCP_PATH}`);
  log('AIエージェント側の接続例: claude mcp add --transport http rashinban http://127.0.0.1:3766/mcp');
});

httpServer.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    log(`ポート${HTTP_PORT}が使用中です。すでにサーバーが起動していないか確認してください。`);
    process.exit(1);
  }
  log(`HTTPサーバーエラー: ${err.message}`);
});

// -------------------------------------------------------
// 終了処理
// -------------------------------------------------------

function shutdown() {
  log('シャットダウンします...');
  for (const [, s] of sessions) {
    try { s.transport.close(); } catch { /* 終了処理中のエラーは無視 */ }
  }
  wss.close();
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
