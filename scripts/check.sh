#!/usr/bin/env bash
#
# Verifica se o ambiente do laboratório está íntegro. Roda no terminal do
# code-server:
#
#   curl -sS https://raw.githubusercontent.com/labzinho/spark-advanced-performance-demo/main/scripts/check.sh | bash
#
# Use este script sempre que uma seção do laboratório não se comportar como o
# texto descreve: ele diz o que está faltando em vez de deixar você adivinhar.
#
set -uo pipefail

FALHAS=0
PROJETO=/home/barbosa/project
INFOBARSHOP=$PROJETO/dados/infobarshop

ok()    { printf '  \033[32m✓\033[0m %s\n' "$1"; }
falha() { printf '  \033[31m✗\033[0m %s\n' "$1"; FALHAS=$((FALHAS + 1)); }
aviso() { printf '  \033[33m!\033[0m %s\n' "$1"; }
titulo(){ printf '\n\033[1m%s\033[0m\n' "$1"; }

# Responde 0 se a porta TCP local estiver aceitando conexões
porta_aberta() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

titulo "Ferramentas"
if ! command -v spark-submit >/dev/null 2>&1; then
    falha "spark-submit não encontrado no PATH"
    echo; echo "Este script roda no terminal do code-server, não no CloudShell nem no seu computador."
    exit 1
fi
VERSAO_SPARK=$(spark-submit --version 2>&1 | grep -o 'version [0-9.]*' | head -1 | awk '{print $2}')
[ -n "$VERSAO_SPARK" ] && ok "Apache Spark $VERSAO_SPARK" || falha "spark-submit não informou a versão do Spark"
VERSAO_JAVA=$(java -version 2>&1 | head -1 | grep -o '"[0-9.]*"' | tr -d '"')
[ -n "$VERSAO_JAVA" ] && ok "Java $VERSAO_JAVA" || falha "Java ausente — o Spark roda na JVM"
VERSAO_PY=$(python3 -c 'import platform; print(platform.python_version())' 2>/dev/null)
[ -n "$VERSAO_PY" ] && ok "Python $VERSAO_PY" || falha "Python ausente"
VERSAO_IPY=$(ipython --version 2>/dev/null)
[ -n "$VERSAO_IPY" ] && ok "IPython $VERSAO_IPY (o interpretador do shell pyspark)" \
    || falha "IPython ausente — o shell pyspark depende dele"
VERSOES_PD=$("${PYSPARK_PYTHON:-python3}" -c 'import pandas, pyarrow; print(pandas.__version__, pyarrow.__version__)' 2>/dev/null)
if [ -n "$VERSOES_PD" ]; then
    ok "pandas ${VERSOES_PD% *} e pyarrow ${VERSOES_PD#* } (as pandas UDFs da seção 9)"
else
    falha "pandas ou pyarrow ausente — a imagem do laboratório deve ser a v2 ou posterior"
fi

titulo "Dados da infobarshop"
PREPARANDO=0
if grep -q 'FALHOU' /var/log/lab/carga.log 2>/dev/null; then
    falha "a preparação dos dados falhou (veja /var/log/lab/carga.log)"
elif grep -q '^Dados prontos' /var/log/lab/carga.log 2>/dev/null || [ -f /var/lib/lab/.dados-preparados ]; then
    ok "preparação do primeiro boot concluída"
else
    aviso "preparação em andamento (de 1 a 2 minutos) — acompanhe com: cat /var/log/lab/carga.log"
    PREPARANDO=1
fi
FALTANDO=0
for conjunto in pedidos pagamentos clientes; do
    if [ -f "$INFOBARSHOP/$conjunto/_SUCCESS" ]; then
        ok "dados/infobarshop/$conjunto ($(du -sh "$INFOBARSHOP/$conjunto" | cut -f1))"
    elif [ "$PREPARANDO" -eq 1 ]; then
        aviso "dados/infobarshop/$conjunto: ainda sendo gerado"
        FALTANDO=1
    else
        falha "dados/infobarshop/$conjunto ausente ou incompleto (rode: preparar-dados)"
        FALTANDO=1
    fi
done

titulo "Spark"
if [ "$FALTANDO" -eq 0 ]; then
    printf '  … rodando um job de teste (uns 15 segundos)\r'
    JOB=$(mktemp --suffix=.py)
    cat > "$JOB" <<'PY'
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("check").getOrCreate()
for conjunto in ["pedidos", "pagamentos", "clientes"]:
    print("CONTAGEM", conjunto, spark.read.parquet(f"dados/infobarshop/{conjunto}").count())
spark.stop()
PY
    TESTE=$(cd "$PROJETO" && timeout 120 spark-submit --master 'local[2]' \
        --conf spark.ui.enabled=false --conf spark.eventLog.enabled=false "$JOB" 2>/dev/null)
    rm -f "$JOB"
    printf '\r\033[K'
    if echo "$TESTE" | grep -q '^CONTAGEM pedidos 10000000$' \
        && echo "$TESTE" | grep -q '^CONTAGEM pagamentos 10000000$' \
        && echo "$TESTE" | grep -q '^CONTAGEM clientes 15001$'; then
        ok "job de teste: 10.000.000 pedidos, 10.000.000 pagamentos e 15.001 clientes"
    elif [ -z "$TESTE" ]; then
        falha "o job de teste não terminou (rode à mão: pyspark — e veja a mensagem de erro)"
    else
        falha "contagens diferentes das esperadas: $(echo "$TESTE" | sed 's/CONTAGEM //' | tr '\n' ' ')(rode: preparar-dados)"
    fi
else
    aviso "job de teste não executado: faltam dados"
fi
if porta_aberta 18080; then
    ok "History Server respondendo (porta 18080)"
else
    falha "History Server fora do ar (suba com: start-history-server.sh)"
fi
if porta_aberta 4040; then
    ok "há uma aplicação Spark aberta: Spark UI em http://<IP>:8080/proxy/4040/jobs/"
    if porta_aberta 4041; then
        aviso "há mais de uma aplicação aberta (porta 4041): feche os shells pyspark extras — a função medir lê a 4040"
    fi
else
    aviso "nenhuma aplicação Spark aberta (a Spark UI só existe com o pyspark ou um spark-submit rodando)"
fi

# O que o aluno cria ao longo do roteiro: ausência é aviso, não falha.
titulo "O que você já criou"
confere_criado() {
    local caminho=$1 secao=$2
    if [ -e "$PROJETO/$caminho" ]; then
        ok "$caminho ($(du -sh "$PROJETO/$caminho" | cut -f1))"
    else
        aviso "$caminho: ainda não criado — seção $secao"
    fi
}
confere_criado saida/pedidos_fragmentado 8.b
confere_criado saida/pedidos_compactado 8.c
confere_criado saida/pedidos_por_uf 8.d
confere_criado jobs/experimento.py 11.a
confere_criado saida/experimento 11.b
confere_criado jobs/relatorio_lento.py 12.a
confere_criado saida/desafio/relatorio_lento 12.a
confere_criado saida/desafio/relatorio_rapido 12.b

titulo "Resultado"
if [ "$FALHAS" -eq 0 ] && [ "$PREPARANDO" -eq 1 ]; then
    printf '  \033[33mQuase lá: os dados ainda estão sendo gerados. Espere um minuto e rode de novo.\033[0m\n\n'
    exit 0
fi
if [ "$FALHAS" -eq 0 ]; then
    printf '  \033[32mAmbiente pronto.\033[0m\n\n'
    exit 0
fi
printf '  \033[31m%d verificação(ões) falharam.\033[0m\n' "$FALHAS"
cat <<'FIM'

  Para repor os dados (só o que estiver faltando é copiado ou gerado; nada do
  que você criou é apagado):

    preparar-dados

FIM
exit 1
