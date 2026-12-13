import { Machines, fetch, initSync } from "./build/worker/coconutclaw_gateway.js";
import module from "./build/worker/coconutclaw_gateway_bg.wasm";

initSync({ module });

export { Machines };

const paths = new Set([
    "/v1/telegram",
    "/v1/machine/join",
    "/v1/machine/claim",
    "/v1/machine/poll",
    "/v1/machine/result",
    "/v1/machine/tasks",
]);

export default {
    async fetch(request, env, context) {
        const url = new URL(request.url);
        if (request.method !== "POST" || !paths.has(url.pathname)) {
            return Response.json({ error: "not_found" }, { status: 404 });
        }
        return fetch(request, env, context);
    },
};
