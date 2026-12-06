import { SPARK, DRV, EXE, GRAY, NOTE, BAD, WHITE, CM, INK, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Window functions: partição, ordem e moldura", 34)];

els.push(box(null, 20, 70, 1140, 105, null, NOTE, { strokeWidth: 1 }));
els.push(text(40, 80,
  'Window.partitionBy("uf")               → partição: as linhas de cada UF, juntas\n' +
  '      .orderBy(F.desc("faturamento"))  → ordem: dentro de cada partição\n' +
  '      .rowsBetween(início, fim)        → moldura: quais linhas entram no cálculo',
  20, INK, { fontFamily: 3 }));

// ranking
els.push(...frame(20, 200, 560, 480, "row_number() sobre a partição", CM));
const cab = (x, y) => {
  els.push(box(null, x, y, 120, 45, "uf", WHITE), box(null, x + 120, y, 240, 45, "produto", WHITE),
           box(null, x + 360, y, 160, 45, "posição", WHITE));
};
cab(40, 250);
const linhas = [["SP", "TV", 1], ["SP", "GELADEIRA", 2], ["SP", "NOTEBOOK", 3], ["SP", "TABLET", 4],
                ["AL", "TV", 1], ["AL", "GELADEIRA", 2], ["AL", "NOTEBOOK", 3]];
linhas.forEach(([uf, p, n], i) => {
  const y = 300 + i * 45 + (i >= 4 ? 15 : 0);
  const c = n > 3 ? GRAY : uf === "SP" ? DRV : EXE;
  els.push(box(null, 40, y, 120, 40, uf, c), box(null, 160, y, 240, 40, p, c),
           box(null, 400, y, 160, 40, n > 3 ? `${n} ✗` : `${n} ✓`, c));
});
els.push(text(40, 637, "filtro posição ≤ 3: o top 3 de cada UF", 20));

// moldura
els.push(...frame(600, 200, 560, 480, "moldura do acumulado", SPARK));
const meses = ["jan", "fev", "mar", "abr", "mai"];
meses.forEach((m, i) => {
  const atual = i === 3;
  els.push(box(null, 640, 255 + i * 60, 160, 48, atual ? `${m} ← atual` : m,
    i <= 3 ? (atual ? SPARK : EXE) : GRAY));
});
els.push(arr(830, 255, 830, 255 + 3 * 60 + 48, SPARK, { startArrowhead: "bar", endArrowhead: "bar", strokeWidth: 3 }));
els.push(text(850, 330, "sum() desta\nmoldura =\nacumulado até abr", 20, SPARK));
els.push(text(640, 565, "rowsBetween(unboundedPreceding,\n            currentRow)", 20, INK));
export default els;
