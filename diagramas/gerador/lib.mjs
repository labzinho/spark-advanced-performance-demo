// Helpers da API de skeleton do Excalidraw + paleta dos diagramas do lab Spark.
// s: traço; b: fundo; t: tom escuro para texto (contraste >= 4,5:1 sobre o fundo claro)
export const SPARK = { s: "#e8590c", b: "#ffe8cc", t: "#9c3a06" };  // Spark (laranja)
export const DRV = { s: "#1971c2", b: "#d0ebff", t: "#1864ab" };    // driver
export const EXE = { s: "#2f9e44", b: "#d3f9d8", t: "#1f6b30" };    // executores / workers
export const CM = { s: "#6741d9", b: "#e5dbff", t: "#5f3dc4" };     // cluster manager / master
export const STO = { s: "#0c8599", b: "#c5f6fa", t: "#0b7285" };    // armazenamento (arquivos, S3)
export const GRAY = { s: "#868e96", b: "#f1f3f5", t: "#495057" };
export const NOTE = { s: "#1e1e1e", b: "#fff9db", t: "#1e1e1e" };
export const OK = { s: "#2f9e44", b: "#d3f9d8", t: "#1f6b30" };
export const BAD = { s: "#e03131", b: "#ffe3e3", t: "#b02525" };
export const WHITE = { s: "#1e1e1e", b: "#ffffff", t: "#1e1e1e" };
export const BRONZE = { s: "#a0522d", b: "#f4e1d2", t: "#7a3e1d" };
export const PRATA = { s: "#495057", b: "#e9ecef", t: "#343a40" };
export const OURO = { s: "#b08900", b: "#fff3bf", t: "#6e5600" };
export const INK = "#1e1e1e";

// Regras de legibilidade do CLAUDE.md: nenhum texto abaixo de 20 px (títulos >= 32 px).
export const FONTE_MIN = 20;
const confere = (size, t) => {
  if (size < FONTE_MIN) throw new Error(`fonte ${size}px < ${FONTE_MIN}px: ${JSON.stringify(t).slice(0, 60)}`);
  return size;
};
const cor = (c) => (typeof c === "string" ? c : c.t);

let n = 0;
const uid = (p) => `${p}${++n}`;

export function box(id, x, y, w, h, text, c, extra = {}) {
  const el = {
    type: "rectangle", id: id || uid("r"), x, y, width: w, height: h,
    strokeColor: c.s, backgroundColor: c.b, fillStyle: "solid",
    strokeWidth: 2, roughness: 1, roundness: { type: 3 }, ...extra,
  };
  if (text) el.label = { text, fontSize: confere(extra.fontSize || 20, text), strokeColor: INK, ...(extra.labelExtra || {}) };
  delete el.fontSize; delete el.labelExtra;
  return el;
}
export function frame(x, y, w, h, title, c, extra = {}) {
  return [
    box(null, x, y, w, h, null, { s: c.s, b: "transparent" }, { strokeStyle: "dashed", roundness: null, ...extra }),
    text(x + 14, y + 10, title, extra.titleSize || 22, c),
  ];
}
export function arr(x1, y1, x2, y2, c = WHITE, extra = {}) {
  const via = extra.via || [];
  delete extra.via;
  const pts = [[0, 0], ...via.map(([a, b]) => [a - x1, b - y1]), [x2 - x1, y2 - y1]];
  return { type: "arrow", x: x1, y: y1, width: Math.abs(x2 - x1), height: Math.abs(y2 - y1), points: pts,
    strokeColor: c.s, strokeWidth: 2, roughness: 1, endArrowhead: "arrow", ...extra };
}
export function text(x, y, t, size = 20, color = INK, extra = {}) {
  return { type: "text", x, y, text: t, fontSize: confere(size, t), strokeColor: cor(color), ...extra };
}
