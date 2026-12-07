import { describe, assert, test, beforeEach, afterEach, vi } from "vitest";
import Client from "@/Client";

class FakeEventSource {
    static instances: Array<FakeEventSource> = [];

    url: string;
    closed = false;
    // when set, close() fires the handler that was attached at construction time
    // (like undici does after close()), even if the SDK has since detached it
    static errorAfterClose = false;

    private staleOnerror: any = null;
    private _onerror: any = null;
    get onerror() {
        return this._onerror;
    }
    set onerror(fn: any) {
        if (fn) {
            this.staleOnerror = fn;
        }
        this._onerror = fn;
    }
    private listeners: { [key: string]: Array<Function> } = {};

    constructor(url: string) {
        this.url = url;
        FakeEventSource.instances.push(this);
    }

    addEventListener(name: string, fn: Function) {
        (this.listeners[name] = this.listeners[name] || []).push(fn);
    }

    removeEventListener(name: string, fn: Function) {
        this.listeners[name] = (this.listeners[name] || []).filter((f) => f !== fn);
    }

    close() {
        this.closed = true;
        if (FakeEventSource.errorAfterClose && this.staleOnerror) {
            const fn = this.staleOnerror;
            queueMicrotask(() => fn({}));
        }
    }

    emit(name: string, data: any, lastEventId = "") {
        for (const fn of this.listeners[name] || []) {
            fn({ data: JSON.stringify(data), lastEventId });
        }
    }
}

describe("RealtimeService", function () {
    let submitted: Array<{ clientId: string; subscriptions: Array<string> }> = [];

    beforeEach(function () {
        FakeEventSource.instances = [];
        FakeEventSource.errorAfterClose = false;
        submitted = [];
        vi.stubGlobal("fetch", async (url: string, config: any) => {
            submitted.push(JSON.parse(config.body));
            return { url, status: 204, headers: new Headers(), json: async () => ({}) };
        });
    });

    afterEach(function () {
        vi.unstubAllGlobals();
    });

    function newClient() {
        const client = new Client("http://test");
        client.realtime.eventSourceFactory = (url: string) =>
            new FakeEventSource(url) as any;
        return client;
    }

    // emits PB_CONNECT on the n-th (1-based) created event source
    async function connect(n: number, clientId: string) {
        await vi.waitFor(() => assert.isAtLeast(FakeEventSource.instances.length, n));
        const es = FakeEventSource.instances[n - 1];
        es.emit("PB_CONNECT", { clientId, protocol: 1 }, clientId);
        return es;
    }

    test("eventSourceFactory is used instead of the global EventSource", async function () {
        const client = newClient();

        const p = client.realtime.subscribe("topic", () => {});
        await connect(1, "c1");
        await p;

        assert.equal(FakeEventSource.instances.length, 1);
        assert.equal(FakeEventSource.instances[0].url, "http://test/api/realtime");
        assert.equal(client.serverProtocol, 1);
        assert.deepEqual(submitted[0], { clientId: "c1", subscriptions: ["topic"] });
    });

    test("pause() closes the connection and resume() resubmits the subscriptions", async function () {
        const client = newClient();

        const events: Array<any> = [];
        const p = client.realtime.subscribe("topic", (d) => events.push(d));
        const es1 = await connect(1, "c1");
        await p;
        assert.isTrue(client.realtime.isConnected);

        client.realtime.pause();
        assert.isTrue(es1.closed);
        assert.isTrue(client.realtime.isPaused);
        assert.isFalse(client.realtime.isConnected);

        // subscribing while paused only registers locally (no new connection)
        await client.realtime.subscribe("topic2", () => {});
        assert.equal(FakeEventSource.instances.length, 1);

        const resumed = client.realtime.resume();
        const es2 = await connect(2, "c2");
        await resumed;

        assert.isFalse(client.realtime.isPaused);
        assert.isTrue(client.realtime.isConnected);
        assert.deepEqual(submitted[submitted.length - 1], {
            clientId: "c2",
            subscriptions: ["topic", "topic2"],
        });

        // the original listener still receives events
        es2.emit("topic", { action: "create" });
        assert.deepEqual(events, [{ action: "create" }]);
    });

    test("resume() without subscriptions does not connect", async function () {
        const client = newClient();

        client.realtime.pause();
        await client.realtime.resume();

        assert.equal(FakeEventSource.instances.length, 0);
        assert.isFalse(client.realtime.isPaused);
    });

    test("rapid pause()/resume() cycles with late onerror after close() end up connected", async function () {
        FakeEventSource.errorAfterClose = true;
        const client = newClient();
        const events: Array<any> = [];

        const p = client.realtime.subscribe("topic", (d) => events.push(d));
        await connect(1, "c1");
        await p;

        const resumes: Array<Promise<void>> = [];
        for (let i = 0; i < 10; i++) {
            client.realtime.pause();
            resumes.push(client.realtime.resume());
        }

        // connect the latest event source
        await vi.waitFor(() => assert.isTrue(FakeEventSource.instances.length >= 2));
        const last = FakeEventSource.instances.length;
        const es = await connect(last, "cN");
        await Promise.all(resumes); // must not reject

        // give stale handlers a chance to run
        await new Promise((r) => setTimeout(r, 50));

        assert.isTrue(client.realtime.isConnected);
        assert.isFalse(client.realtime.isPaused);
        assert.equal(FakeEventSource.instances.length, last, "no extra reconnects");
        assert.deepEqual(submitted[submitted.length - 1], {
            clientId: "cN",
            subscriptions: ["topic"],
        });
        es.emit("topic", { ok: 1 });
        assert.deepEqual(events, [{ ok: 1 }]);
    });

    test("unsubscribe() while paused does not send a request", async function () {
        const client = newClient();

        client.realtime.pause();
        const unsubA = await client.realtime.subscribe("A", () => {});
        await client.realtime.subscribe("B", () => {});
        await unsubA();

        assert.equal(submitted.length, 0);
        assert.equal(FakeEventSource.instances.length, 0);

        const resumed = client.realtime.resume();
        await connect(1, "c1");
        await resumed;

        assert.deepEqual(submitted, [{ clientId: "c1", subscriptions: ["B"] }]);
    });

    test("pause() before the queued connect runs does not open an EventSource", async function () {
        const client = newClient();

        const p = client.realtime.subscribe("topic", () => {});
        client.realtime.pause();
        await p;
        await new Promise((r) => setTimeout(r, 10));

        assert.equal(FakeEventSource.instances.length, 0);
    });

    test("pause() calls onDisconnect with the kept subscriptions", async function () {
        const client = newClient();
        const calls: Array<Array<string>> = [];
        client.realtime.onDisconnect = (subs) => calls.push(subs);

        const p = client.realtime.subscribe("topic", () => {});
        await connect(1, "c1");
        await p;
        client.realtime.pause();

        assert.deepEqual(calls, [["topic"]]);
    });

    test("an aborted in-flight submit from before pause() does not affect the resumed connection", async function () {
        const client = newClient();
        let hold = true;
        const pending: Array<Function> = [];
        vi.stubGlobal("fetch", async (url: string, config: any) => {
            const body = JSON.parse(config.body);
            if (hold) {
                // first submit hangs until aborted
                await new Promise((_, reject) => {
                    config.signal?.addEventListener("abort", () =>
                        reject(new DOMException("Aborted", "AbortError")),
                    );
                    pending.push(reject);
                });
            }
            submitted.push(body);
            return { url, status: 204, headers: new Headers(), json: async () => ({}) };
        });

        client.realtime.subscribe("topic", () => {}).catch(() => {});
        await connect(1, "c1"); // submit now hangs
        await vi.waitFor(() => assert.equal(pending.length, 1));

        client.realtime.pause(); // aborts the pending submit
        hold = false;
        const resumed = client.realtime.resume();
        await connect(2, "c2");
        await resumed;
        await new Promise((r) => setTimeout(r, 50));

        assert.isTrue(client.realtime.isConnected);
        assert.equal(FakeEventSource.instances.length, 2, "no teardown/reconnect");
        assert.deepEqual(submitted[submitted.length - 1], {
            clientId: "c2",
            subscriptions: ["topic"],
        });
    });

    test("resume() is a no-op when not paused", async function () {
        const client = newClient();

        const p = client.realtime.subscribe("topic", () => {});
        await connect(1, "c1");
        await p;

        await client.realtime.resume();

        assert.equal(FakeEventSource.instances.length, 1);
    });
});
