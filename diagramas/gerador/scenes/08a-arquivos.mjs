import { SPARK, EXE, STO, NOTE, GRAY, BAD, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Arquivos pequenos e partitionBy", 34)];

// linha 1: fragmentado x compactado
els.push(...frame(20, 70, 560, 290, "✗ 500 arquivos de ~1 MB", BAD));
for (let r = 0; r < 4; r++) for (let c = 0; c < 12; c++)
  els.push(box(null, 40 + c * 42, 120 + r * 40, 32, 30, null, GRAY));
els.push(text(40, 290, "cada arquivo: abrir, ler o rodapé,\nplanejar; no S3, uma requisição", 20));
els.push(...frame(600, 70, 560, 290, "✓ 4 arquivos de ~120 MB", EXE));
for (let c = 0; c < 4; c++) els.push(box(null, 625 + c * 130, 120, 110, 150, "120 MB", STO));
els.push(text(620, 290, "coalesce(4) antes de gravar:\no custo fixo é pago 4 vezes", 20));

// linha 2: partitionBy
els.push(...frame(20, 390, 560, 330, "partitionBy(\"uf\"): tasks × UFs", SPARK));
const tasks = ["task 0", "task 1", "task 2"], ufs = ["uf=SP", "uf=RJ", "uf=AL"];
tasks.forEach((t, i) => els.push(box(`a${i}`, 40, 445 + i * 75, 150, 55, t, EXE)));
ufs.forEach((u, j) => els.push(box(`f${j}`, 380, 445 + j * 75, 180, 55, `${u}: 3 arq.`, STO)));
tasks.forEach((_, i) => ufs.forEach((_, j) => els.push(arr(190, 472 + i * 75, 380, 472 + j * 75, WHITE))));
els.push(text(40, 670, "6 tasks × 20 UFs = 120 arquivos", 20));

els.push(...frame(600, 390, 560, 330, "repartition(\"uf\") antes: 1 por UF", SPARK));
const tam = [["uf=SP", 300], ["uf=RJ", 120], ["uf=AL", 90]];
tam.forEach(([u, w], i) => {
  els.push(box(null, 620, 445 + i * 75, 150, 55, `task ${i}`, EXE));
  els.push(arr(770, 472 + i * 75, 820, 472 + i * 75, WHITE));
  els.push(box(null, 820, 445 + i * 75, w, 55, i === 0 ? `${u}: 1 arquivo` : u, STO));
});
els.push(text(620, 670, "20 arquivos, mas SP é muito maior:\no skew da coluna vai junto", 20));
export default els;
