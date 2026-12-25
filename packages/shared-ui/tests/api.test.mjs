import assert from "node:assert/strict";
import { test } from "node:test";

const storage = new Map();
globalThis.window = { location: { origin: "http://portal.local" } };
globalThis.localStorage = {
  getItem: (key) => storage.get(key) ?? null,
  setItem: (key, value) => storage.set(key, value),
  removeItem: (key) => storage.delete(key),
};

test("explicit backend base, token fencing, and 204 response", async () => {
  process.env.NEXT_PUBLIC_API_URL = "http://127.0.0.1:18000/api/";
  const { api, setAuth, withAuthToken } = await import("../src/lib/api.ts?explicit");
  setAuth("unit-test-token", {});
  const calls = [];
  globalThis.fetch = async (url, options) => {
    calls.push([url, options]);
    return new Response(null, { status: 204 });
  };
  assert.equal(await api.get("/auth/me"), undefined);
  assert.equal(calls[0][0], "http://127.0.0.1:18000/api/auth/me");
  assert.equal(calls[0][1].headers.Authorization, "Bearer unit-test-token");
  await assert.rejects(api.get("https://unrelated.example/api/auth/me"), /outside/);
  assert.throws(() => withAuthToken("https://unrelated.example/api/stream"), /outside/);
  assert.equal(calls.length, 1);
});

test("same-origin API fallback does not double-prefix discovery paths", async () => {
  delete process.env.NEXT_PUBLIC_API_URL;
  const { api } = await import("../src/lib/api.ts?sameOrigin");
  globalThis.fetch = async (url) => {
    assert.equal(url, "/api/v1/discovery/sources/status");
    return new Response(JSON.stringify([]));
  };
  assert.deepEqual(await api.discovery.getSourcesStatus(), []);
});
