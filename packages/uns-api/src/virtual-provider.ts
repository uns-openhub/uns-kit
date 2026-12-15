import type { RuntimeRouteDeployment } from "@uns-kit/core/runtime/route-registration.js";
import {
  VIRTUAL_JWT_AUDIENCE,
  VIRTUAL_JWT_TYPE,
  type VirtualDefinition,
  VirtualDiscovery,
  VirtualReadError,
  bindVirtualAttributes,
  virtualDelegationSchema,
  virtualDigest,
} from "@uns-kit/core/runtime/virtual-attributes.js";
import { type VirtualHandler, executeVirtualRead, virtualRequestSchema } from "@uns-kit/core/runtime/virtual-read.js";
import type MqttProxy from "@uns-kit/core/uns-mqtt/mqtt-proxy.js";
import type { Request, Response } from "express";

import { OperatorJwtVerifier } from "./operator-jwt.js";

export type VirtualRegistration = {
  manifest: unknown;
  configuration: unknown;
  handlers: Record<string, VirtualHandler>;
};
type MqttConnection = Pick<MqttProxy, "event" | "publish" | "isConnected">;
type Options = VirtualRegistration & {
  deployment: RuntimeRouteDeployment;
  ready: () => boolean;
  mqtt: MqttConnection;
  jwksUrl: string;
  fetch?: typeof fetch;
};

/** One internal, read-only endpoint. No Swagger, Catalog, arbitrary endpoint or raw bearer fallback. */
export class VirtualProvider {
  private readonly verifier: OperatorJwtVerifier;
  private readonly discovery: VirtualDiscovery;
  private readonly definitions: VirtualDefinition[];
  private readonly used = new Map<string, number>();
  private readonly handlers = new Map<string, VirtualHandler>();
  private readonly running = new Set<Promise<unknown>>();
  private closed = false;
  constructor(private readonly options: Options) {
    this.verifier = new OperatorJwtVerifier(options.jwksUrl, options.fetch, { type: VIRTUAL_JWT_TYPE, audience: VIRTUAL_JWT_AUDIENCE });
    this.definitions = bindVirtualAttributes(options.deployment.rttNode, options.manifest, options.configuration);
    for (const d of this.definitions) {
      const id = d.operation.id;
      if (!Object.hasOwn(options.handlers, id) || typeof options.handlers[id] !== "function")
        throw new Error("Missing registered virtual read handler");
      this.handlers.set(id, options.handlers[id]!);
    }
    this.discovery = new VirtualDiscovery(
      options.deployment,
      this.definitions,
      (topic, body, opts) => {
        if (options.mqtt.isConnected)
          void options.mqtt.publish(topic, body, opts).catch(() => {
            /* liveness expires */
          });
      },
      this.ready,
    );
  }
  private ready = () => !this.closed && this.options.ready() && this.options.mqtt.isConnected;
  private connected = (status: { event: string; value: number }) => {
    if (status.event === "mqtt-connected" && status.value === 1) this.discovery.reconnect();
  };
  start() {
    this.options.mqtt.event.on("mqttProxyStatus", this.connected);
    this.discovery.start();
  }
  announce() {
    this.discovery.reconnect();
  }
  async drain() {
    await Promise.allSettled([...this.running]);
  }
  stop() {
    this.closed = true;
    this.options.mqtt.event.off("mqttProxyStatus", this.connected);
    this.discovery.stop();
  }

  private async authorize(token: string, body: unknown) {
    const denied = () => new VirtualReadError("virtual_access_denied", 403);
    if (!/^UNS-Virtual [^\s]{1,16384}$/.test(token)) throw denied();
    const claims = await this.verifier.verify(token.slice("UNS-Virtual ".length)).catch(() => {
      throw denied();
    });
    const bound = virtualDelegationSchema.safeParse(claims.unsVirtualRead);
    const request = virtualRequestSchema.safeParse(body);
    if (
      !bound.success ||
      !request.success ||
      typeof claims.exp !== "number" ||
      typeof claims.iat !== "number" ||
      claims.iat > Math.floor(Date.now() / 1000) + 2 ||
      claims.exp - claims.iat > 30 ||
      claims.exp * 1000 <= Date.now()
    )
      throw denied();
    const grant = bound.data;
    const def = this.definitions.find((d) => d.topic === request.data.topic);
    if (
      !def ||
      virtualDigest(def) !== grant.definitionDigest ||
      grant.definitionDigest !== request.data.definitionDigest ||
      virtualDigest(request.data) !== grant.requestDigest ||
      virtualDigest(grant.target) !== virtualDigest(this.options.deployment)
    )
      throw denied();
    for (const [key, until] of this.used) if (until <= Date.now()) this.used.delete(key);
    if (this.used.has(grant.jti)) throw denied();
    if (!this.ready() || this.running.size >= 4 || this.used.size >= 4096) throw new VirtualReadError("virtual_unavailable", 503);
    this.used.set(grant.jti, claims.exp * 1000);
    return { definition: def, query: request.data.query };
  }

  async respond(req: Request, res: Response) {
    const abort = new AbortController();
    const close = () => abort.abort();
    res.once("close", close);
    res.setHeader("Cache-Control", "no-store");
    try {
      if (!req.is("application/json") || Object.keys(req.query).length) throw new VirtualReadError("virtual_request_invalid");
      const { definition, query } = await this.authorize(req.headers.authorization ?? "", req.body);
      const handler = this.handlers.get(definition.operation.id)!;
      const result = await executeVirtualRead(
        definition,
        query,
        (ctx) => {
          // An uncooperative handler keeps its capacity slot until it really exits.
          if (!this.ready() || this.running.size >= 4 || res.destroyed) throw new VirtualReadError("virtual_unavailable", 503);
          const work = Promise.resolve(handler(ctx));
          this.running.add(work);
          const done = () => this.running.delete(work);
          void work.then(done, done);
          return work;
        },
        abort.signal,
      );
      if (!res.destroyed) res.json(result);
    } catch (error) {
      const status = error instanceof VirtualReadError && [400, 403, 413, 422, 502, 504].includes(error.status) ? error.status : 503;
      if (!res.destroyed) res.status(status).json({ error: status === 403 ? "virtual_access_denied" : "virtual_read_failed" });
    } finally {
      res.off("close", close);
    }
  }
}
