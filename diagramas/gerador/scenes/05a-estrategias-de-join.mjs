import { SPARK, DRV, EXE, STO, NOTE, WHITE, CM, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Broadcast hash join e sort-merge join", 34)];

// broadcast
els.push(...frame(20, 75, 560, 520, "broadcast hash join", EXE));
els.push(box("cli", 160, 130, 280, 75, "clientes (< 1 MB)\ncoletados no driver", DRV));
for (let i = 0; i < 3; i++) {
  const x = 40 + i * 180;
  els.push(box(null, x, 290, 160, 95, `cópia de\nclientes`, DRV));
  els.push(arr(300, 205, x + 80, 290, DRV));
  els.push(box(null, x, 400, 160, 95, `pedidos\npartição ${i}`, STO));
}
els.push(text(40, 515, "✓ os pedidos não saem do lugar:\nnenhum shuffle do lado grande", 20, EXE));

// sort-merge
els.push(...frame(600, 75, 560, 520, "sort-merge join: shuffle dos dois lados", SPARK));
const origens = [["pedidos\n0", STO], ["pedidos\n1", STO], ["pedidos\n2", STO], ["clientes\n0", DRV], ["clientes\n1", DRV]];
origens.forEach(([t, c], j) => els.push(box(null, 615 + j * 106, 130, 96, 75, t, c)));
for (let i = 0; i < 3; i++) {
  const x = 620 + i * 180;
  els.push(box(null, x, 380, 160, 115, `chave ${["A", "B", "C"][i]}:\nordena os\ndois lados`, CM));
  origens.forEach((_, j) => els.push(arr(663 + j * 106, 205, x + 80, 380, SPARK)));
}
els.push(text(620, 515, "✗ os dois lados são redistribuídos\npela chave e ordenados", 20, SPARK));

els.push(box(null, 20, 620, 1140, 75,
  "Shuffle hash join: redistribui como o sort-merge, mas, em vez de ordenar, monta em cada\n" +
  "partição uma tabela hash do lado menor, que precisa caber inteira na memória da task.",
  NOTE, { strokeWidth: 1 }));
export default els;
