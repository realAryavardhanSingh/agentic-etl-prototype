import { existsSync } from "node:fs";
import { defineConfig } from "@playwright/test";

// Use a browser that is already on the machine, if CHROMIUM names one
const executablePath = existsSync(process.env.CHROMIUM ?? "") ? process.env.CHROMIUM : undefined;

export default defineConfig({
  testDir: "tests/site",
  testMatch: "*.spec.mjs",
  fullyParallel: true,
  forbidOnly: Boolean(process.env.CI),
  reporter: "list",
  timeout: 90_000,
  expect: { timeout: 20_000 }, // a busy machine needs several seconds for a run
  use: { baseURL: "http://127.0.0.1:8123", launchOptions: { executablePath } },
  projects: [
    { name: "phone", use: { viewport: { width: 360, height: 740 }, hasTouch: true } },
    { name: "desktop", use: { viewport: { width: 1280, height: 800 } } },
  ],
  webServer: {
    command: "python3 -m http.server 8123 --bind 127.0.0.1 --directory dist",
    url: "http://127.0.0.1:8123",
    stderr: "ignore",
  },
});
