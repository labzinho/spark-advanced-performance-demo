import { SPARK, EXE, GRAY, NOTE, BAD, INK, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "Um job é tão lento quanto a sua task mais lenta", 34)];
els.push(text(160, 62, "stage 1", 24, EXE));
els.push(text(830, 62, "stage 2", 24, EXE));

const y0 = 105, alt = 55, passo = 70;
const s1 = [220, 260, 200, 520];
const s2 = [200, 180, 230, 190];
s1.forEach((w, i) => {
  const y = y0 + i * passo;
  els.push(text(20, y + 14, `núcleo ${i + 1}`, 20));
  if (w === 520) {
    els.push(box(`t1${i}`, 160, y, w, alt, "✗ task com skew: 2 milhões de pedidos", BAD));
  } else {
    els.push(box(`t1${i}`, 160, y, w, alt, "task", EXE));
    els.push(box(`p${i}`, 160 + w, y, 520 - w, alt, "parado", GRAY, { strokeStyle: "dashed" }));
  }
  els.push(box(`t2${i}`, 830, y, s2[i], alt, "task", EXE));
});
els.push(box("sh", 700, y0, 110, 3 * passo + alt, "shuffle:\ngrava\ne lê", SPARK));

els.push(arr(160, 400, 1150, 400, { s: INK }));
els.push(text(1060, 410, "tempo", 20));

els.push(box(null, 20, 460, 1140, 110, null, NOTE, { strokeWidth: 1 }));
els.push(text(40, 472,
  "1. O stage 1 só termina quando a sua task mais lenta termina: os outros núcleos esperam.\n" +
  "2. O stage 2 só começa depois do shuffle: todas as tasks do stage 1 precisam\n" +
  "    ter gravado os seus dados antes que qualquer task do stage 2 possa lê-los.", 20));
export default els;
