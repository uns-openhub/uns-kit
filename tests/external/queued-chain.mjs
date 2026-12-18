import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { createQueuedMqttHandoverApproval, observeQueuedMqttHandover } from "../../packages/uns-core/dist/runtime/queued-handover-mqtt.js";

const { connectAsync } = createRequire(new URL("../../packages/uns-core/package.json", import.meta.url))("mqtt");
const fixture = fileURLToPath(new URL("./queued-peer.mjs", import.meta.url));
const root = mkdtempSync(join(realpathSync(tmpdir()), "queued-chain-"));
const children = [];
const host = "127.0.0.1";
const server = createServer().listen(0, host);
await once(server, "listening");
const port = server.address().port;
await new Promise((resolve) => server.close(resolve));
const config = join(root, "broker.conf");
writeFileSync(config, "listener " + port + " 127.0.0.1\nallow_anonymous true\npersistence false\n");
const broker = spawn("mosquitto", ["-c", config], { stdio: "ignore" });
const wire = new Map();
let client;

async function waitFor(test, label, timeout = 15_000) {
  const end = Date.now() + timeout;
  while (!test()) {
    if ([broker, ...children].some((p) => p.exitCode !== null || p.signalCode)) throw Error("Process exited during " + label);
    if (Date.now() > end) throw Error("Timeout during " + label);
    await sleep(30);
  }
}

async function chain(qos) {
  const dir = join(root, qos);
  mkdirSync(dir);
  const topic = "test/" + randomUUID();
  const events = () => (existsSync(join(dir, "events")) ? readFileSync(join(dir, "events"), "utf8").trim().split("\n") : []);
  const owners = Array.from("ABC", (label, i) => ({
    label,
    id: randomUUID(),
    queue: String(i).repeat(64),
    path: join(dir, label),
    qos: Number(qos[i]),
  }));
  // Only consecutive durable inputs share a broker session. A return to 1 after
  // a 0 must never replay the retired session's backlog over the new writer.
  for (const [i, node] of owners.entries()) {
    node.session = node.qos && owners[i - 1]?.qos ? owners[i - 1].session : randomUUID();
  }
  function enroll(node, grant) {
    const file = join(node.path, "grant");
    writeFileSync(file + ".new", JSON.stringify(grant), { mode: 0o600 });
    renameSync(file + ".new", file);
  }
  function launch(node, grant) {
    mkdirSync(node.path);
    writeFileSync(join(node.path, "package.json"), JSON.stringify({ name: "queued-example", version: "1.0.0" }));
    const file = join(node.path, "grant");
    if (grant) enroll(node, grant);
    node.child = spawn(process.execPath, [fixture, node.label, String(port), topic, node.queue, String(node.qos), node.session], {
      cwd: node.path,
      stdio: ["ignore", "ignore", "inherit"],
      env: {
        PATH: process.env.PATH,
        UNS_HANDOVER_LAUNCH_ID: node.id,
        UNS_QUEUED_MQTT_MANAGED_GRANT_FILE: file,
        ...(grant && {
          UNS_QUEUED_MQTT_GRANT_FILE: file,
          UNS_QUEUED_HANDOVER_ROLE: "target",
          UNS_QUEUED_HANDOVER_BINDING: JSON.stringify(grant.approval.binding),
        }),
      },
    });
    children.push(node.child);
  }
  const event = (node, name) => [node.label, node.child.pid, name].join(" ");
  const seen = (node, name) => events().includes(event(node, name));
  const until = (node, name) => waitFor(() => seen(node, name), qos + " " + event(node, name), 40_000);
  async function send(node, id) {
    await client.publishAsync(topic, id, { qos: 1 });
    await until(node, "accepted-" + id);
  }
  try {
    launch(owners[0]);
    await until(owners[0], "ready");
    const transfers = [0, 1].map((index) => {
      const from = owners[index],
        to = owners[index + 1];
      const gap = !from.qos || !to.qos;
      const binding = {
        protocol: 1,
        operationId: randomUUID(),
        reviewedChecksum: "a".repeat(64),
        expiresAt: Date.now() + 60_000,
        sourceLaunchId: from.id,
        targetLaunchId: to.id,
        sourceQueueIdentity: from.queue,
        targetQueueIdentity: to.queue,
        ...(gap && { acceptedInputLoss: true }),
      };
      const grants = createQueuedMqttHandoverApproval(binding, { source: from.qos, target: to.qos });
      return { from, to, gap, grants, observer: observeQueuedMqttHandover(grants.approval) };
    });
    let count = 0;
    for (const [index, { from, to, gap, grants, observer }] of transfers.entries()) {
      const proof = () => observer.topics.every((t) => wire.has(t)) && observer.complete(...observer.topics.map((t) => wire.get(t)));
      await send(from, "before" + index);
      launch(to, grants.target);
      enroll(from, grants.source);
      if (!gap) {
        // Publish to the persistent session after disconnect and before resumption.
        await until(from, "closed");
        await client.publishAsync(topic, "offline" + index, { qos: 1 });
        writeFileSync(join(from.path, "resume"), "");
        await until(to, "accepted-offline" + index);
        count++;
      }
      await until(from, "draining");
      await send(to, "during" + index);
      if (index === 0) {
        // A new grant on disk must not replace the first peer while A is draining.
        const next = transfers[1];
        enroll(to, next.grants.source);
        await sleep(1000);
        assert(!wire.has(next.observer.topics[0]));
        enroll(to, grants.target);
      }
      assert(!seen(to, "released") && !seen(to, "write-during" + index) && !proof());
      writeFileSync(join(from.path, "finish"), "");
      await waitFor(proof, qos + " receipts");
      const { source, target } = proof();
      assert.equal(source.launchId, from.id);
      assert.equal(target.launchId, to.id);
      assert.equal(
        source.queues.every((q) => q.pending === 0 && q.inFlight === 0),
        true,
      );
      assert.equal(Boolean(target.evidence.closedAt && target.evidence.openedAt >= target.evidence.closedAt), gap);
      const sequence = [
        event(from, "closed"),
        event(to, "open"),
        event(from, "draining"),
        event(to, "accepted-during" + index),
        event(from, "write-before" + index),
        event(from, "confirmed"),
        event(from, "fenced"),
        event(to, "released"),
        event(to, "write-during" + index),
      ];
      assert.deepEqual(
        events().filter((line) => sequence.includes(line)),
        sequence,
      );
      if (!gap) assert(events().indexOf(event(to, "write-offline" + index)) > events().indexOf(event(from, "fenced")));
      count += 2;
    }
    const writes = events()
      .filter((line) => line.includes(" write-"))
      .map((line) => line.split(" write-")[1]);
    assert.equal(writes.length, count);
    assert.equal(new Set(writes).size, count);
    console.log(qos, "B PID", owners[1].child.pid, "two verified transfers,", count, "verified writes");
  } catch (e) {
    console.error(
      qos,
      events(),
      [...wire.values()].map((v) => {
        const { status } = JSON.parse(v);
        return [status.phase, status.reason];
      }),
    );
    throw e;
  }
}

async function stop(child) {
  if (!child.pid || child.exitCode !== null || child.signalCode) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  const timer = setTimeout(() => child.kill("SIGKILL"), 3000);
  await exited;
  clearTimeout(timer);
}
try {
  await once(broker, "spawn");
  for (let attempt = 0; ; attempt++) {
    try {
      client = await connectAsync("mqtt://" + host + ":" + port, { reconnectPeriod: 0, connectTimeout: 2000 });
      break;
    } catch (error) {
      if (attempt >= 20 || broker.exitCode !== null) throw error;
      await sleep(100);
    }
  }
  client.on("message", (topic, body) => wire.set(topic, body));
  await client.subscribeAsync("uns-infra/queued-handover-v1/#", { qos: 1 });
  const chains = Array.from({ length: 8 }, (_, i) => i.toString(2).padStart(3, "0"));
  const results = await Promise.allSettled(chains.map(chain));
  const failures = results.filter((result) => result.status === "rejected");
  if (failures.length) throw new AggregateError(failures.map((failure) => failure.reason));
} finally {
  await Promise.all(children.map(stop));
  await client?.endAsync(true);
  await stop(broker);
  rmSync(root, { recursive: true, force: true });
}
