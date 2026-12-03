import { hostname } from "node:os";

import { bindExternalReadProvider } from "../tools/auth/service-token-provider.js";
import { catalogAccessDigest } from "./catalog-publication.js";
import { deriveConfiguredUnsAccess, resolveConfiguredCatalogPublicationManifest } from "./configured-service-access.js";
import { parseServiceAccessDeclaration } from "./service-access.js";

export function externalInstanceApprovalDigest(name: string, version: string, declaration: unknown, config: unknown): string {
  const configured = declaration && typeof declaration === "object" && "protocol" in declaration && declaration.protocol === 2;
  if (!configured) {
    return catalogAccessDigest({ name, version, access: parseServiceAccessDeclaration(declaration) });
  }
  const permissions = deriveConfiguredUnsAccess(declaration, config).policy;
  const publications =
    "publications" in declaration && declaration.publications
      ? resolveConfiguredCatalogPublicationManifest(declaration.publications, config)
      : undefined;
  return catalogAccessDigest({ name, version, access: { permissions, ...(publications ? { publications } : {}) } });
}

/** A launch credential is specific to this registration. Never use it as a user or workload JWT. */
export async function connectExternalInstance(options: {
  controllerBase: string;
  instanceId: string;
  bootstrap: string;
  approvalDigest: string;
  onLost: () => void;
}) {
  const base = new URL(options.controllerBase);
  if (
    base.username ||
    base.password ||
    base.pathname !== "/" ||
    base.search ||
    base.hash ||
    !(base.protocol === "https:" || (base.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(base.hostname)))
  )
    throw Error("External registrations require HTTPS or a loopback controller.");
  if (!/^[a-f0-9-]{36}$/i.test(options.instanceId)) throw Error("Invalid external registration ID.");
  const post = (path: string, secret: string, body: unknown) =>
    fetch(new URL(`/api/external-instances/${options.instanceId}/${path}`, base), {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(5000),
      headers: { "content-type": "application/json", authorization: "Bearer " + secret },
      body: JSON.stringify(body),
    });
  const host = hostname();
  const result = await post("launch", options.bootstrap, {
    approvalDigest: options.approvalDigest,
    ...(/^[A-Za-z0-9._-]{1,253}$/.test(host) ? { host } : {}),
  });
  if (result.status !== 201) throw Error("External launch was declined. Check the approval, expiry and active launch.");
  const data = (await result.json()) as { launchId: string; lease: string };
  if (typeof data.launchId !== "string" || typeof data.lease !== "string") throw Error("Invalid launch response.");
  let closed = false;
  let cached: { token: string; until: number } | undefined;
  const unsTokenProvider = {
    getAccessToken: async () => {
      if (closed) return undefined;
      if (cached && cached.until > Date.now()) return cached.token;
      const start = Date.now();
      const res = await post("uns-token", data.lease, { launchId: data.launchId });
      if (res.status === 403) return undefined;
      if (!res.ok) throw Error("External UNS credential unavailable.");
      const body = (await res.json()) as { accessToken: string };
      if (typeof body.accessToken !== "string" || closed) return undefined;
      cached = { token: body.accessToken, until: start + 15000 };
      return cached.token;
    },
  };
  const unbind = bindExternalReadProvider(unsTokenProvider);
  const heartbeat = (stop: boolean) => post("heartbeat", data.lease, { launchId: data.launchId, stop });
  const timer = setInterval(async () => {
    try {
      if ((await heartbeat(false)).ok) return;
    } catch {
      /* report lease loss below */
    }
    if (!closed) {
      closed = true;
      unbind();
      clearInterval(timer);
      options.onLost();
    }
  }, 15000);
  timer.unref();
  return {
    launchId: data.launchId,
    tokenProvider: { getAccessToken: async () => (closed ? undefined : data.lease) },
    async close() {
      if (closed) return;
      closed = true;
      unbind();
      clearInterval(timer);
      await heartbeat(true);
    },
  };
}

export async function connectExternalInstanceFromEnvironment(options: {
  name: string;
  version: string;
  declaration: unknown;
  config: unknown;
  onLost: () => void;
  env?: NodeJS.ProcessEnv;
}) {
  const env = options.env ?? process.env;
  if (!env.UNS_EXTERNAL_INSTANCE_ID && !env.UNS_EXTERNAL_BOOTSTRAP) return undefined;
  if (!env.UNS_EXTERNAL_INSTANCE_ID || !env.UNS_EXTERNAL_BOOTSTRAP || !env.UNS_CONTROLLER_PUBLIC_BASE)
    throw Error("Incomplete external registration. Import the .env issued by the Controller.");
  return connectExternalInstance({
    controllerBase: env.UNS_CONTROLLER_PUBLIC_BASE,
    instanceId: env.UNS_EXTERNAL_INSTANCE_ID,
    bootstrap: env.UNS_EXTERNAL_BOOTSTRAP,
    approvalDigest: externalInstanceApprovalDigest(options.name, options.version, options.declaration, options.config),
    onLost: options.onLost,
  });
}

type CatalogWork = { ticket: string; operationId: string; input: Record<string, unknown> };
/** The external process makes outbound calls. User credentials stay with the broker. */
export function serveExternalCatalog(
  controllerBase: string,
  instanceId: string,
  session: Awaited<ReturnType<typeof connectExternalInstance>>,
  execute: (request: CatalogWork) => Promise<unknown>,
) {
  let stopped = false;
  async function send(action: string, body: Record<string, unknown>) {
    const lease = await session.tokenProvider.getAccessToken();
    if (!lease) throw Error("External launch is inactive.");
    const response = await fetch(new URL("/api/catalog-publications/external/" + action, controllerBase), {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(5000),
      headers: { "content-type": "application/json", authorization: "Bearer " + lease },
      body: JSON.stringify({ instanceId, launchId: session.launchId, ...body }),
    });
    if (!response.ok) throw Error("External Catalog request unavailable.");
    return response.json();
  }
  let timer: ReturnType<typeof setTimeout>;
  const poll = async () => {
    let delay = 1000;
    try {
      const { request } = (await send("poll", {})) as { request: CatalogWork | null };
      if (request && !stopped) {
        try {
          const value = await execute(request);
          if (!stopped) await send("complete", { ticket: request.ticket, ok: true, value });
        } catch {
          if (!stopped) await send("complete", { ticket: request.ticket, ok: false });
        }
      }
    } catch {
      delay = 5000;
    }
    if (!stopped) {
      timer = setTimeout(() => void poll(), delay);
      timer.unref();
    }
  };
  void poll();
  return () => {
    stopped = true;
    clearTimeout(timer);
  };
}
