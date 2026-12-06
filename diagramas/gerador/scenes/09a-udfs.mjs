import { SPARK, DRV, EXE, GRAY, NOTE, WHITE, box, arr, text } from "../lib.mjs";

const els = [text(20, 10, "UDF Python, pandas UDF e função nativa", 34)];

const linha = (y, titulo, jvm, py, ida, volta, cPy, cArr) => {
  els.push(text(20, y - 40, titulo, 24));
  els.push(box(null, 20, y, 380, 90, jvm, SPARK));
  els.push(box(null, 780, y, 380, 90, py, cPy));
  if (ida) {
    els.push(arr(400, y + 25, 780, y + 25, cArr));
    els.push(arr(780, y + 65, 400, y + 65, cArr));
    els.push(text(420, y - 30, ida, 20, cArr));
    els.push(text(420, y + 95, volta, 20, cArr));
  }
};
linha(110, "UDF Python", "executor (JVM)", "processo Python:\num objeto por valor,\numa chamada por linha",
  "lotes Arrow", "os resultados, em lotes Arrow", DRV, DRV);
linha(330, "pandas UDF", "executor (JVM)", "processo Python:\numa série por lote,\numa chamada vetorizada",
  "lotes Arrow", "uma série de resultados por lote", DRV, EXE);
linha(550, "função nativa (F.when)", "executor (JVM):\ncódigo gerado pelo Spark", "✗ processo Python\nnão usado",
  null, null, GRAY, null);
els.push(text(420, 575, "nada atravessa a fronteira;\no Catalyst enxerga a regra", 20, EXE));

els.push(box(null, 20, 690, 1140, 75,
  "Ordem de preferência: função nativa → pandas UDF → UDF Python.\n" +
  "No plano, as duas UDFs aparecem como ArrowEvalPython: a diferença está do lado do Python.",
  NOTE, { strokeWidth: 1 }));
export default els;
