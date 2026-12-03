import { afterEach, expect, it, vi } from "vitest";

import { connectExternalInstance, connectExternalInstanceFromEnvironment } from "../packages/uns-core/src/runtime/external-instance.js";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

it("leaves an ordinary launch alone", async () => {
  expect(
    await connectExternalInstanceFromEnvironment({ name: "meter", version: "1.0", env: {}, declaration: {}, config: {}, onLost: vi.fn() }),
  ).toBeUndefined();
});

it("maintains a launch lease and releases it on shutdown", async () => {
  vi.useFakeTimers();
  const post = vi
    .fn()
    .mockResolvedValueOnce(Response.json({ launchId: "launch", lease: "lease" }, { status: 201 }))
    .mockImplementation(async () => new Response(null, { status: 204 }));
  vi.stubGlobal("fetch", post);
  const onLost = vi.fn();
  const session = await connectExternalInstance({
    controllerBase: "http://localhost:3200",
    instanceId: "bf858762-773a-41f0-b489-baabffbaf261",
    bootstrap: "bootstrap",
    approvalDigest: "digest",
    onLost,
  });
  expect(await session.tokenProvider.getAccessToken()).toBe("lease");
  await vi.advanceTimersByTimeAsync(15000);
  expect(JSON.parse(post.mock.calls[1]![1].body).stop).toBe(false);
  await session.close();
  expect(JSON.parse(post.mock.calls[2]![1].body).stop).toBe(true);
  expect(await session.tokenProvider.getAccessToken()).toBeUndefined();
  await vi.advanceTimersByTimeAsync(15000);
  expect(post).toHaveBeenCalledTimes(3);
  expect(onLost).not.toHaveBeenCalled();
});
