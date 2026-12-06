// node export-all.mjs <dir_saida> [nome ...]  → <nome>.svg + <nome>.excalidraw (+ prev/<nome>.png e prev/<nome>-880.png)
// Falha se algum SVG passar de 1200 px de largura ou tiver fonte abaixo de 20 px (regras do CLAUDE.md).
// Usa o Excalidraw (API de skeleton) num Chromium headless do Playwright.
import { chromium } from "playwright";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { execFileSync } from "node:child_process";

const OUT = path.resolve(process.argv[2]);
let names = process.argv.slice(3);
if (!names.length) names = fs.readdirSync("scenes").filter((f) => f.endsWith(".mjs")).map((f) => f.slice(0, -4)).sort();
fs.mkdirSync("prev", { recursive: true });
const LARGURA_MAX = 1200; // CLAUDE.md: o GitHub mostra o README numa coluna de ~880 px
let falhas = 0;
const scenes = {};
for (const nm of names) scenes[nm] = (await import(`./scenes/${nm}.mjs?${Date.now()}`)).default;

// o Excalidraw vem do npm, empacotado com o esbuild (sem CDN), e é servido localmente com as fontes
if (!fs.existsSync("build/excalidraw.js")) {
  fs.writeFileSync("entrada.js", 'import * as EX from "@excalidraw/excalidraw";\nwindow.EX = EX;\n');
  execFileSync("npx", ["esbuild", "entrada.js", "--bundle", "--format=iife", "--outfile=build/excalidraw.js", "--minify",
    "--define:process.env.NODE_ENV=\"production\"", "--log-level=error"], { stdio: "inherit" });
}
const PROD = "node_modules/@excalidraw/excalidraw/dist/prod";
const srv = http.createServer((req, res) => {
  const u = decodeURIComponent(req.url.split("?")[0]);
  const f = u === "/" ? null : u.startsWith("/excalidraw.js") ? "build/excalidraw.js" : path.join(PROD, u);
  if (!f) { res.setHeader("content-type", "text/html"); return res.end("<!doctype html><html><body></body></html>"); }
  fs.readFile(f, (e, d) => {
    if (e) { res.statusCode = 404; return res.end(); }
    res.setHeader("content-type", f.endsWith(".js") ? "text/javascript" : f.endsWith(".woff2") ? "font/woff2" : "application/octet-stream");
    res.end(d);
  });
}).listen(0);
const porta = srv.address().port;
// CHROMIUM: caminho de um Chromium já instalado (opcional; padrão: o do Playwright)
const browser = await chromium.launch(process.env.CHROMIUM ? { executablePath: process.env.CHROMIUM } : {});
const page = await browser.newPage();
page.on("pageerror", (e) => console.log("[pageerror]", e.message));
await page.goto(`http://127.0.0.1:${porta}/`);
await page.evaluate((u) => { window.EXCALIDRAW_ASSET_PATH = u; }, `http://127.0.0.1:${porta}/`);
await page.addScriptTag({ url: `http://127.0.0.1:${porta}/excalidraw.js` });
for (const [nm, els] of Object.entries(scenes)) {
  const res = await page.evaluate(async (els) => {
    const elements = EX.convertToExcalidrawElements(els, { regenerateIds: false });
    const appState = { viewBackgroundColor: "#ffffff", exportBackground: true, exportWithDarkMode: false, gridSize: 20 };
    const svg = await EX.exportToSvg({ elements, appState, files: null, exportPadding: 24 });
    return { svg: svg.outerHTML, scene: EX.serializeAsJSON(elements, appState, {}, "local"),
             w: svg.getAttribute("width"), h: svg.getAttribute("height") };
  }, els);
  fs.writeFileSync(`${OUT}/${nm}.svg`, res.svg);
  fs.writeFileSync(`${OUT}/${nm}.excalidraw`, res.scene);
  const w = Math.ceil(+res.w), h = Math.ceil(+res.h);
  // prévia como o GitHub mostra: 880 px de largura (ou a largura real, se menor)
  const larg = Math.min(w, 880), alt = Math.ceil(h * larg / w);
  const p2 = await browser.newPage({ viewport: { width: w, height: h } });
  await p2.goto(`file://${OUT}/${nm}.svg`);
  await p2.screenshot({ path: `prev/${nm}.png` });
  await p2.close();
  const p3 = await browser.newPage({ viewport: { width: larg, height: alt } });
  await p3.setContent(`<body style="margin:0"><img src="data:image/svg+xml;base64,${Buffer.from(res.svg).toString("base64")}" style="width:${larg}px;display:block"></body>`);
  await p3.waitForTimeout(300);
  await p3.screenshot({ path: `prev/${nm}-880.png` });
  await p3.close();
  const fontes = [...res.svg.matchAll(/font-size="([0-9.]+)/g)].map((m) => +m[1]);
  const fmin = Math.min(...fontes), efetiva = (fmin * larg / w).toFixed(1);
  const ok = w <= LARGURA_MAX && fmin >= 20;
  if (!ok) falhas++;
  console.log(ok ? "ok   " : "FALHA", nm, `${w}x${h}`, `fonte mín ${fmin}px (${efetiva}px efetivos a ${larg}px)`);
}
await browser.close();
srv.close();
if (falhas) { console.log(`${falhas} diagrama(s) fora das regras de legibilidade`); process.exit(1); }
