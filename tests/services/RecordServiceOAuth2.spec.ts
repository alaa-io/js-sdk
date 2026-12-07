import { describe, assert, test, vi, afterEach } from "vitest";
import Client from "@/Client";

class FakeEventSource {
    static instances: Array<FakeEventSource> = [];
    private listeners: { [key: string]: Array<Function> } = {};
    onerror: any = null;

    constructor(public url: string) {
        FakeEventSource.instances.push(this);
    }
    addEventListener(name: string, fn: Function) {
        (this.listeners[name] = this.listeners[name] || []).push(fn);
    }
    removeEventListener(name: string, fn: Function) {
        this.listeners[name] = (this.listeners[name] || []).filter((f) => f !== fn);
    }
    close() {}
    emit(name: string, data: any, lastEventId = "") {
        for (const fn of this.listeners[name] || []) {
            fn({ data: JSON.stringify(data), lastEventId });
        }
    }
}

describe("RecordService authWithOAuth2() redirect", function () {
    afterEach(function () {
        vi.unstubAllGlobals();
        FakeEventSource.instances = [];
    });

    test("Should subscribe to @oauth2 with the redirect option and the client's eventSourceFactory", async function () {
        const submitted: Array<any> = [];
        let authBody: any;
        vi.stubGlobal("fetch", async (url: string, config: any) => {
            let body: any = {};
            if (url.includes("/auth-methods")) {
                body = {
                    oauth2: {
                        enabled: true,
                        providers: [
                            {
                                name: "google",
                                authURL: "https://p/auth?x=1&redirect_uri=",
                                codeVerifier: "v",
                            },
                        ],
                    },
                };
            } else if (url.endsWith("/api/realtime")) {
                submitted.push(JSON.parse(config.body));
            } else if (url.endsWith("/auth-with-oauth2")) {
                authBody = JSON.parse(config.body);
                body = { token: "t", record: { id: "r1" } };
            }
            return { url, status: 200, headers: new Headers(), json: async () => body };
        });

        const client = new Client("http://test");
        client.realtime.eventSourceFactory = (url: string) =>
            new FakeEventSource(url) as any;

        let openedURL = "";
        const p = client.collection("users").authWithOAuth2({
            provider: "google",
            appRedirect: "myapp://auth",
            urlCallback: (u) => {
                openedURL = u;
            },
        });

        await vi.waitFor(() => assert.equal(FakeEventSource.instances.length, 1));
        const es = FakeEventSource.instances[0];
        es.emit("PB_CONNECT", { clientId: "cid" }, "cid");

        await vi.waitFor(() => assert.isNotEmpty(openedURL));
        const topic = submitted[0].subscriptions[0] as string;
        assert.equal(submitted[0].clientId, "cid");
        assert.match(topic, /^@oauth2\?options=/);
        const opts = JSON.parse(decodeURIComponent(topic.split("options=")[1]));
        assert.deepEqual(opts.query, { redirect: "myapp://auth" });
        assert.include(openedURL, "state=cid");

        es.emit(topic, { state: "cid", code: "abc" });
        const authData = await p;

        assert.equal(authData.token, "t");
        assert.equal(authBody.code, "abc");
        assert.isUndefined(authBody.redirect);
    });
});
