import { SPARK, EXE, GRAY, NOTE, BAD, WHITE, box, arr, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Adaptive Query Execution: replanejar com o tamanho real", 34)];

els.push(box("a", 20, 75, 330, 70, "stage executado", EXE));
els.push(box("b", 415, 75, 330, 70, "o shuffle grava: o Spark\nmede o tamanho real", SPARK));
els.push(box("c", 810, 75, 350, 70, "replaneja o restante\ndo plano", SPARK));
els.push(arr(350, 110, 415, 110, WHITE), arr(745, 110, 810, 110, WHITE));

const X = [20, 410, 800], W = 360, Y = 185;
els.push(...frame(X[0], Y, W, 420, "1. juntar partições", EXE));
els.push(...frame(X[1], Y, W, 420, "2. trocar o join", EXE));
els.push(...frame(X[2], Y, W, 420, "3. dividir o skew", EXE));

// 1
els.push(text(X[0] + 20, Y + 55, "antes: 200 partições\npequenas", 20));
for (let i = 0; i < 9; i++) els.push(box(null, X[0] + 20 + i * 36, Y + 125, 28, 50, null, GRAY));
els.push(text(X[0] + 20 + 9 * 36, Y + 135, "…", 22));
els.push(arr(X[0] + 180, Y + 185, X[0] + 180, Y + 245, WHITE));
els.push(box(null, X[0] + 20, Y + 255, 320, 70, "depois: 1 partição", EXE));
els.push(text(X[0] + 20, Y + 340, "alvo: 64 MB por partição", 20));

// 2
els.push(box(null, X[1] + 20, Y + 55, 320, 95, "planejado:\nSortMergeJoin\n(estimativa: 470 MB)", GRAY));
els.push(arr(X[1] + 180, Y + 150, X[1] + 180, Y + 205, WHITE));
els.push(box(null, X[1] + 20, Y + 210, 320, 95, "executado:\nBroadcastHashJoin\n(medido: < 10 MB)", EXE));
els.push(text(X[1] + 20, Y + 320, "depois do filtro, o lado\npequeno cabe no broadcast", 20));

// 3
els.push(text(X[2] + 20, Y + 55, "antes: uma partição\nmuito maior que as outras", 20));
for (let i = 0; i < 3; i++) els.push(box(null, X[2] + 20 + i * 45, Y + 155, 35, 40, null, GRAY));
els.push(box(null, X[2] + 155, Y + 125, 185, 70, "✗ skew", BAD));
els.push(arr(X[2] + 247, Y + 195, X[2] + 247, Y + 245, WHITE));
for (let i = 0; i < 3; i++) els.push(box(null, X[2] + 25 + i * 108, Y + 255, 98, 70, `1/3`, EXE));
els.push(text(X[2] + 20, Y + 340, "o outro lado é replicado\npara cada pedaço", 20));

els.push(box(null, 20, 635, 1140, 70,
  "O AQE age nas fronteiras de shuffle: só ali o Spark conhece o tamanho real dos dados.",
  NOTE, { strokeWidth: 1 }));
export default els;
