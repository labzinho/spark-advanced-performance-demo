import { SPARK, EXE, STO, NOTE, CM, box, text, frame } from "../lib.mjs";

const els = [text(20, 10, "Cache: pagar uma vez por um resultado reusado", 34)];

const caro = (y, x = 250) => box(null, x, y, 460, 55, "ler, juntar e filtrar", SPARK);
const agrega = (x, y) => box(null, x, y, 120, 55, "agrega", EXE);

els.push(...frame(20, 70, 1140, 200, "sem cache: cada ação refaz o join", SPARK));
els.push(text(40, 125, "por UF", 22), caro(115), agrega(710, 115));
els.push(text(40, 195, "por produto", 22), caro(185), agrega(710, 185));

els.push(...frame(20, 300, 1140, 270, "com cache: a primeira ação paga e guarda", EXE));
els.push(text(40, 355, "materializa", 22), caro(345), box(null, 710, 345, 200, 55, "grava no cache", CM));
els.push(text(40, 425, "por UF", 22), box(null, 250, 415, 150, 55, "lê do cache", STO), agrega(400, 415));
els.push(text(40, 495, "por produto", 22), box(null, 250, 485, 150, 55, "lê do cache", STO), agrega(400, 485));

els.push(box(null, 20, 600, 1140, 75,
  "A materialização custa um pouco mais que uma consulta; a conta fecha a partir da\n" +
  "segunda reutilização. Guarde o menor DataFrame possível e libere com unpersist().",
  NOTE, { strokeWidth: 1 }));
export default els;
