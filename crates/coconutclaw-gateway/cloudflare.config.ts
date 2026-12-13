import { bindings, defineConfig, exports } from "@cloudflare/config";

const machines = "Machines";

export default defineConfig(() => ({
    worker: {
        name: "coconutclaw",
        entrypoint: "worker.mjs",
        compatibilityDate: "2026-07-30",
        workersDev: false,
        previewUrls: false,
        exports: {
            [machines]: exports.durableObject({ storage: "sqlite" }),
        },
        env: {
            MACHINES: bindings.durableObject({ worker: "coconutclaw", exportName: machines }),
            TELEGRAM_BOT_TOKEN: bindings.secret(),
            TELEGRAM_WEBHOOK_SECRET: bindings.secret(),
            TELEGRAM_CHAT_ID: bindings.secret(),
            TELEGRAM_TOPIC_ID: bindings.secret(),
            WORKER_SIGNING_KEY: bindings.secret(),
            BOT_USERNAME: bindings.text(""),
        },
    },
}));
