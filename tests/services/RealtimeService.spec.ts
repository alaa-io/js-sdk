import { describe, assert, test, beforeEach, afterEach, vi } from "vitest";
import Client from "@/Client";

class FakeEventSource {
    static instances: Array<FakeEventSource> = [];

    url: string;
    closed = false;
    onerror: any = null;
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

    test("resume() is a no-op when not paused", async function () {
        const client = newClient();

        const p = client.realtime.subscribe("topic", () => {});
        await connect(1, "c1");
        await p;

        await client.realtime.resume();

        assert.equal(FakeEventSource.instances.length, 1);
    });
});
