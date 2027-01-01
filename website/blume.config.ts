import { typeTableDetailsIds } from "@tai-kun/blume-integrations";
import { defineConfig } from "blume";
import { orama } from "blume/search";

export default defineConfig({
  title: "taskqueue",
  description: "Go 向けのインメモリ優先度付きタスクキュー",
  integrations: [typeTableDetailsIds()],
  content: {
    root: "docs",
  },
  i18n: {
    defaultLocale: "ja",
    locales: [
      { code: "ja", label: "日本語" },
      { code: "en", label: "English" },
    ],
  },
  search: orama(),
  theme: {
    accent: "teal",
    mode: "system",
  },
  deployment: {
    site: "https://tai-kun.github.io",
    base: "/taskqueue",
  },
});
