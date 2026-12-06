import { SPARK, DRV, EXE, STO, NOTE, WHITE, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "Salting: espalhar a chave pesada por N partições", 34)];

els.push(box(null, 20, 75, 360, 95, "pedidos do cliente 15001\n2 milhões de linhas\nsal = rand() × 8", STO));
els.push(box(null, 800, 75, 360, 95, "cliente 15001\n1 linha\nexplode(0 … 7)", DRV));

const linhas = [["0", 205], ["1", 300], ["…", 395], ["7", 490]];
for (const [s, y] of linhas) {
  if (s === "…") { els.push(text(190, y + 15, "…", 28), text(970, y + 15, "…", 28), text(570, y + 15, "…", 28)); continue; }
  els.push(box(null, 20, y, 360, 70, `(15001, ${s})\n~250 mil pedidos`, STO));
  els.push(box(null, 470, y, 240, 70, `task: sal ${s}`, EXE));
  els.push(box(null, 800, y, 360, 70, `(15001, ${s})\nAtacadão Barbosa`, DRV));
  els.push(arr(380, y + 35, 470, y + 35, WHITE), arr(800, y + 35, 710, y + 35, WHITE));
}
els.push(arr(200, 170, 200, 205, STO), arr(980, 170, 980, 205, DRV));
els.push(text(470, 95, "join por\n(id_cliente, sal)", 22, SPARK));

els.push(box(null, 20, 590, 1140, 75,
  "Ganho: a chave pesada vira 8 tasks de 1/8 do tamanho.\n" +
  "Preço: o lado dos clientes fica 8 vezes maior, e o shuffle leva uma coluna a mais.",
  NOTE, { strokeWidth: 1 }));
export default els;
