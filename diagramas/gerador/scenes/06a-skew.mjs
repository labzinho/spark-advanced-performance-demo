import { EXE, GRAY, NOTE, BAD, INK, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "Skew: uma partição recebe a chave pesada", 34)];

els.push(text(20, 70, "linhas em cada partição do shuffle de um join por id_cliente", 22));
const base = 400;
for (let i = 0; i < 16; i++) {
  const x = 30 + i * 42;
  if (i === 6) els.push(box(null, x, base - 290, 32, 290, null, BAD, { strokeWidth: 3 }));
  else els.push(box(null, x, base - 22, 32, 22, null, EXE));
}
els.push(arr(20, base, 720, base, { s: INK }, { endArrowhead: null }));
els.push(text(30, base + 10, "200 partições (16 mostradas)", 20));
els.push(arr(380, 150, 300, 150, BAD));
els.push(text(395, 120, "✗ a partição do cliente 15001:\n2 milhões de pedidos", 22, BAD));
els.push(text(395, 300, "as outras: cerca de 50 mil\npedidos cada", 22, EXE));

els.push(text(760, 70, "num cluster com 200 núcleos", 22));
for (let i = 0; i < 5; i++) els.push(box(null, 760, 115 + i * 48, 70, 36, null, EXE));
els.push(text(840, 120, "199 tasks: dezenas\nde milissegundos", 20, EXE));
els.push(box(null, 760, 360, 400, 40, "✗ 1 task, muitas vezes mais longa", BAD));

els.push(box(null, 20, 460, 1140, 75,
  "O stage termina quando a task do Atacadão termina. Mais máquinas não ajudam:\n" +
  "a partição pesada continua inteira numa task só.",
  NOTE, { strokeWidth: 1 }));
export default els;
