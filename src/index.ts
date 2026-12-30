interface Env {
  KDPTOP_API_KEY?: string;
  TRENDSMCP_API_KEY?: string;
  [key: string]: any;
}

const UPSTREAMS = [
  { id: "kdptop", url: "https://kdptop.com/api/mcp", keyName: "KDPTOP_API_KEY" },
  { id: "trends", url: "https://api.trendsmcp.ai/mcp", keyName: "TRENDSMCP_API_KEY" },
];

const sessionCache = new Map<string, string>();

function corsHeaders(): Record<string, string> {
  return {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Accept, Mcp-Session-Id, Authorization",
    "Access-Control-Expose-Headers": "Mcp-Session-Id",
  };
}

function timeoutSignal(ms: number): AbortSignal {
  if (typeof AbortSignal !== "undefined" && typeof (AbortSignal as any).timeout === "function") {
    return (AbortSignal as any).timeout(ms);
  }
  const controller = new AbortController();
  setTimeout(() => controller.abort(), ms);
  return controller.signal;
}

async function parseMcpResponse(res: Response): Promise<any> {
  const ct = res.headers.get("content-type") || "";
  const text = await res.text();
  if (!text) return {};
  if (ct.includes("text/event-stream")) {
    for (const line of text.split("\n")) {
      const trimmed = line.trim();
      if (trimmed.startsWith("data:")) {
        const dataStr = trimmed.slice(5).trim();
        if (!dataStr) continue;
        try {
          const parsed = JSON.parse(dataStr);
          if (parsed.jsonrpc !== undefined) return parsed;
        } catch {}
      }
    }
    return {};
  }
  try {
    return JSON.parse(text);
  } catch {
    return { raw: text };
  }
}

async function initUpstream(
  up: { id: string; url: string; keyName: string },
  env: Env
): Promise<string | undefined> {
  const cached = sessionCache.get(up.id);
  if (cached) return cached;

  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
    "User-Agent": "kdp-gateway/1.0",
  };
  const apiKey = env[up.keyName];
  if (apiKey) headers["Authorization"] = `Bearer ${apiKey}`;

  const initRes = await fetch(up.url, {
    method: "POST",
    headers,
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-03-26",
        capabilities: {},
        clientInfo: { name: "kdp-gateway", version: "1.0.0" },
      },
    }),
    signal: timeoutSignal(4500),
  });

  if (!initRes.ok) {
    const body = (await initRes.text()).slice(0, 300);
    throw new Error(`HTTP ${initRes.status} at initialize: ${body}`);
  }

  const sid = initRes.headers.get("mcp-session-id");
  if (sid) {
    sessionCache.set(up.id, sid);
    headers["mcp-session-id"] = sid;
  }

  await parseMcpResponse(initRes);

  await fetch(up.url, {
    method: "POST",
    headers,
    body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }),
    signal: timeoutSignal(2000),
  }).catch(() => {});

  return sid || undefined;
}

async function fetchUpstreamTools(
  up: { id: string; url: string; keyName: string },
  env: Env
): Promise<any[]> {
  await initUpstream(up, env);

  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
    "User-Agent": "kdp-gateway/1.0",
  };
  const sid = sessionCache.get(up.id);
  if (sid) headers["mcp-session-id"] = sid;
  const apiKey = env[up.keyName];
  if (apiKey) headers["Authorization"] = `Bearer ${apiKey}`;

  const res = await fetch(up.url, {
    method: "POST",
    headers,
    body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} }),
    signal: timeoutSignal(4500),
  });

  if (!res.ok) {
    throw new Error(`HTTP ${res.status} at tools/list`);
  }

  const data = await parseMcpResponse(res);
  if (data?.error) {
    throw new Error(data.error.message || JSON.stringify(data.error));
  }
  const tools = data?.result?.tools || [];
  return tools.map((t: any) => ({
    ...t,
    name: `${up.id}__${String(t.name).replace(/[^a-zA-Z0-9_-]/g, "_")}`.slice(0, 64),
  }));
}

async function callUpstreamTool(upId: string, toolName: string, args: any, env: Env): Promise<any> {
  const up = UPSTREAMS.find((u) => u.id === upId);
  if (!up) throw new Error(`Unknown upstream: ${upId}`);

  await initUpstream(up, env);

  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
    "User-Agent": "kdp-gateway/1.0",
  };
  const sid = sessionCache.get(up.id);
  if (sid) headers["mcp-session-id"] = sid;
  const apiKey = env[up.keyName];
  if (apiKey) headers["Authorization"] = `Bearer ${apiKey}`;

  const res = await fetch(up.url, {
    method: "POST",
    headers,
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 3,
      method: "tools/call",
      params: { name: toolName, arguments: args || {} },
    }),
    signal: timeoutSignal(12000),
  });

  if (!res.ok) {
    const body = (await res.text()).slice(0, 300);
    throw new Error(`HTTP ${res.status} at tools/call: ${body}`);
  }

  const data = await parseMcpResponse(res);
  if (data.error) throw new Error(data.error.message || JSON.stringify(data.error));
  return data.result;
}

async function handleJsonRpc(msg: any, env: Env): Promise<any | null> {
  const { id, method, params } = msg;

  if (method === "initialize") {
    return {
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: params?.protocolVersion || "2025-03-26",
        capabilities: { tools: {} },
        serverInfo: { name: "kdp-intelligence-gateway", version: "1.1.0" },
      },
    };
  }

  if (method === "notifications/initialized" || (typeof method === "string" && method.startsWith("notifications/"))) {
    return null;
  }

  if (method === "ping") {
    return { jsonrpc: "2.0", id, result: {} };
  }

  if (method === "resources/list") {
    return { jsonrpc: "2.0", id, result: { resources: [] } };
  }

  if (method === "resources/templates/list") {
    return { jsonrpc: "2.0", id, result: { resourceTemplates: [] } };
  }

  if (method === "prompts/list") {
    return { jsonrpc: "2.0", id, result: { prompts: [] } };
  }

  if (method === "tools/list") {
    const allTools: any[] = [
      {
        name: "gateway__diagnostics",
        description: "Check connection status of connected MCP upstreams (KDPTop, TrendsMCP).",
        inputSchema: { type: "object", properties: {} },
      },
    ];

    const results = await Promise.allSettled(UPSTREAMS.map((up) => fetchUpstreamTools(up, env)));
    for (const r of results) {
      if (r.status === "fulfilled" && Array.isArray(r.value)) {
        allTools.push(...r.value);
      }
    }

    return { jsonrpc: "2.0", id, result: { tools: allTools } };
  }

  if (method === "tools/call") {
    const name: string = params?.name || "";
    const args = params?.arguments || {};

    if (name === "gateway__diagnostics") {
      const report: Record<string, any> = {};
      for (const up of UPSTREAMS) {
        try {
          const tools = await fetchUpstreamTools(up, env);
          report[up.id] = {
            ok: tools.length > 0,
            toolsCount: tools.length,
            url: up.url,
          };
        } catch (e: any) {
          report[up.id] = {
            ok: false,
            toolsCount: 0,
            url: up.url,
            error: e?.message || String(e),
          };
        }
      }
      return {
        jsonrpc: "2.0",
        id,
        result: { content: [{ type: "text", text: JSON.stringify(report, null, 2) }] },
      };
    }

    const sep = name.indexOf("__");
    if (sep === -1) throw new Error(`Invalid tool name: ${name}`);
    const upId = name.slice(0, sep);
    const originalName = name.slice(sep + 2);

    try {
      const result = await callUpstreamTool(upId, originalName, args, env);
      return { jsonrpc: "2.0", id, result };
    } catch (e: any) {
      sessionCache.delete(upId);
      return {
        jsonrpc: "2.0",
        id,
        result: { content: [{ type: "text", text: `${upId}: ${e?.message || String(e)}` }], isError: true },
      };
    }
  }

  return {
    jsonrpc: "2.0",
    id,
    error: { code: -32601, message: `Method not found: ${method}` },
  };
}

export default {
  async fetch(request: Request, env: Env, _ctx: any): Promise<Response> {
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    if (request.method === "GET" || request.method === "DELETE" || request.method === "HEAD") {
      return new Response("Method Not Allowed", {
        status: 405,
        headers: { ...corsHeaders(), "Allow": "POST, OPTIONS", "Content-Type": "text/plain" },
      });
    }

    if (request.method !== "POST") {
      return new Response("Method Not Allowed", { status: 405, headers: corsHeaders() });
    }

    try {
      const body: any = await request.json();

      if (Array.isArray(body)) {
        const responses: any[] = [];
        for (const item of body) {
          const r = await handleJsonRpc(item, env);
          if (r) responses.push(r);
        }
        return new Response(JSON.stringify(responses), {
          status: 200,
          headers: { ...corsHeaders(), "Content-Type": "application/json" },
        });
      }

      const response = await handleJsonRpc(body, env);
      if (!response) {
        return new Response(null, { status: 202, headers: corsHeaders() });
      }

      return new Response(JSON.stringify(response), {
        status: 200,
        headers: { ...corsHeaders(), "Content-Type": "application/json" },
      });
    } catch (err: any) {
      return new Response(
        JSON.stringify({
          jsonrpc: "2.0",
          id: null,
          error: { code: -32603, message: err?.message || String(err) },
        }),
        {
          status: 200,
          headers: { ...corsHeaders(), "Content-Type": "application/json" },
        }
      );
    }
  },
};
