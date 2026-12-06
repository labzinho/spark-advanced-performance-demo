import { SPARK, EXE, STO, NOTE, WHITE, CM, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "O plano físico de faturamento, lido de baixo para cima", 34)];

const row = (i) => 75 + i * 85;
const H = 62;
const meio = (i, t, c) => box(null, 200, row(i), 400, H, t, c);
const esq = (i, t, c) => box(null, 20, row(i), 370, H, t, c);
const dir = (i, t, c) => box(null, 410, row(i), 370, H, t, c);
const nota = (i, t) => box(null, 830, row(i), 330, H, t, NOTE, { strokeWidth: 1 });
const sobe = (x, i) => arr(x, row(i), x, row(i - 1) + H, WHITE);

els.push(meio(0, "HashAggregate\nsum(valor_pagamento)", CM));
els.push(meio(1, "Exchange\n(uf, forma_pagamento)", SPARK));
els.push(meio(2, "HashAggregate\npartial_sum", CM));
els.push(meio(3, "SortMergeJoin\nid_pedido", EXE));
els.push(esq(4, "Sort", WHITE), dir(4, "Sort", WHITE));
els.push(esq(5, "Exchange\n(id_pedido)", SPARK), dir(5, "Exchange\n(id_pedido)", SPARK));
els.push(esq(6, "Filter\nisnotnull(id_pedido)", WHITE), dir(6, "Filter\nstatus", WHITE));
els.push(esq(7, "Scan parquet\npedidos", STO), dir(7, "Scan parquet\npagamentos", STO));

for (const i of [1, 2, 3]) els.push(sobe(400, i));
els.push(arr(205, row(4), 300, row(3) + H, WHITE), arr(595, row(4), 500, row(3) + H, WHITE));
for (const i of [5, 6, 7]) els.push(sobe(205, i), sobe(595, i));

els.push(nota(0, "resultado: uma linha\npor UF e forma"));
els.push(nota(1, "shuffle 2: poucas\ncentenas de linhas"));
els.push(nota(2, "agregação parcial,\nantes do shuffle"));
els.push(nota(3, "a estratégia de join\n(seção 5)"));
els.push(nota(5, "shuffle 1: todas as\nlinhas, pela chave"));
els.push(nota(6, "o filtro de status vem\nantes do join"));
els.push(nota(7, "lê só as colunas\nusadas (pruning)"));
export default els;
