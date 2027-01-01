# Apache Spark avançado: desempenho

Author: Prof. Barbosa<br>
Contact: infobarbosa@gmail.com<br>
Github: [labzinho](https://github.com/labzinho)

<img src="images/spark-logo.svg" alt="Logotipo do Apache Spark: a palavra Spark em preto com uma estrela laranja sobre o k" width="220">

No laboratório [spark-intro-demo](https://github.com/labzinho/spark-intro-demo) você viu **o que** o Apache Spark faz: lê, transforma, agrega e grava dados em paralelo, dividindo o trabalho em jobs, stages e tasks. Este roteiro trata de **quanto custa**: por que uma consulta leva dez segundos e outra, parecida, leva um; como descobrir onde o tempo foi gasto; e o que mudar para gastar menos. O caso continua sendo a **infobarshop**, que cresceu: agora são **10 milhões de pedidos** de dois anos, e um único cliente corporativo, o **Atacadão Barbosa**, responde por um em cada cinco deles.

Na Parte 1 você monta um modelo de onde vai o tempo de um job: leitura, CPU, shuffle, memória e o Python. Na Parte 2 você aprende a medir: lê um plano físico com `explain("formatted")`, encontra cada etapa dele na Spark UI e cria uma pequena função de medição que vai usar até o fim. Na Parte 3 você aplica, uma de cada vez, as alavancas que mais pesam: a *Adaptive Query Execution*, as estratégias de join, o tratamento de *skew*, o cache, o tamanho de partições e arquivos, as UDFs e as window functions — sempre medindo antes e depois. Na Parte 4 você compara configurações com `spark-submit` e o History Server, e o desafio é acelerar um relatório que foi escrito do jeito lento.

Os comandos são copy-paste no terminal do laboratório, na ordem em que aparecem.

---

## O que você vai saber fazer ao final

- Explicar para onde vai o tempo de um job Spark: leitura, CPU, **shuffle**, **spill**, **skew**, excesso de tasks e serialização para o Python.
- Ler um plano físico com `explain("formatted")` e encontrar cada operador dele nas métricas da aba **SQL / DataFrame** da Spark UI.
- Medir um DataFrame de forma justa, sem trazer dados ao driver, e comparar a **mediana** com o **máximo** das tasks de um stage.
- Explicar e observar as três ações da **Adaptive Query Execution** (AQE): juntar partições, trocar a estratégia de join e dividir partições com skew.
- Escolher entre **broadcast hash join**, **sort-merge join** e **shuffle hash join**, e forçar uma estratégia com *hints*.
- Diagnosticar skew pela distribuição das tasks e tratá-lo com o AQE ou com **salting**.
- Usar `cache` quando ele paga a conta, e reconhecer quando não paga.
- Dimensionar partições de leitura, evitar o problema dos **arquivos pequenos** e controlar quantos arquivos um `partitionBy` grava.
- Comparar uma **UDF Python**, uma **pandas UDF** e uma função nativa, e explicar a diferença de custo.
- Usar **window functions** para ranking, acumulados e variação, e saber quando uma agregação faz o mesmo por menos.
- Comparar execuções de um mesmo programa, com configurações diferentes, usando `spark-submit` e o **History Server**.

---

## Pré-requisitos

- Ter feito o [spark-intro-demo](https://github.com/labzinho/spark-intro-demo), ou conhecer o equivalente: a API de DataFrame, transformações e ações, jobs, stages, tasks, shuffle e a Spark UI.
- Uma **conta AWS**: o laboratório funciona em qualquer uma. O ambiente é uma instância EC2 criada por um script, logo a seguir.
- Um navegador. Nada precisa ser instalado: o Spark, o Java, o Python e os dados já vêm no ambiente.

Prefere não usar a nuvem? O mesmo ambiente roda em qualquer máquina com **Docker**, cerca de **8 GB de RAM** e **7 GB de disco** livres — veja o [Apêndice C](#c-execução-local).

---

## Índice

[O ambiente](#o-ambiente)

**Parte 1 — O custo de um job**

1. [Para onde vai o tempo](#1-para-onde-vai-o-tempo)

**Parte 2 — Diagnóstico**

2. [Os dados](#2-os-dados)
3. [Lendo planos e métricas](#3-lendo-planos-e-métricas)

**Parte 3 — As alavancas**

4. [Adaptive Query Execution](#4-adaptive-query-execution)
5. [Joins](#5-joins)
6. [Skew](#6-skew)
7. [Cache](#7-cache)
8. [Partições e arquivos](#8-partições-e-arquivos)
9. [UDFs](#9-udfs)
10. [Window functions](#10-window-functions)

**Parte 4 — Fora do shell**

11. [Experimentos com `spark-submit`](#11-experimentos-com-spark-submit)

[12. Desafio](#12-desafio)

[Referências](#referências)

**Apêndices**

- [A. Encerrando o ambiente](#a-encerrando-o-ambiente)
- [B. Troubleshooting](#b-troubleshooting)
- [C. Execução local](#c-execução-local)
- [D. As configurações usadas no roteiro](#d-as-configurações-usadas-no-roteiro)

---

## O ambiente

O laboratório roda em uma instância **AWS EC2** (`t3.large`: 2 vCPUs e 8 GB de RAM) criada automaticamente a partir do **AWS CloudShell**. A instância executa um único container, `spark-lab`, com o **code-server** (Visual Studio Code no navegador), o **Apache Spark 4.3**, o Java e o Python, e os dados da infobarshop.

> **ATENÇÃO:**
> 1. **Região:** utilize sempre a região **Norte da Virgínia (`us-east-1`)** no Console AWS.
> 2. **Custos:** ligada, a instância custa cerca de US$ 0,10 por hora, e ela **não desliga sozinha**. Ao terminar cada sessão de estudo, pare-a (**Instance state** > **Stop instance**): parada, só o disco é cobrado, cerca de US$ 2,40 por mês. Quando terminar o laboratório de vez, apague-a, como no [Apêndice A](#a-encerrando-o-ambiente).
> 3. **Segurança:** a IDE abre **sem senha**, e a porta 8080 fica aberta para a internet: quem tiver o endereço entra. Não guarde credenciais nem dados pessoais nela. Para liberar o acesso só ao seu computador, edite as regras de entrada do Security Group `lab-spark-sg` no Console EC2 e troque a origem da porta 8080 para **My IP**.
> 4. **Não recrie a máquina para continuar o trabalho:** cada execução do `launch-lab.sh` cria uma instância **nova e vazia**, com data e hora no nome. Se a sua instância já existir, siga as instruções de [Retomando o laboratório](#retomando-o-laboratório). Se precisar mesmo recriar, encerre a anterior (**Instance state** > **Terminate instance**) para não pagar por ela.

### Passo 1: Abrir o AWS CloudShell

1. Faça login no [Console da AWS](https://console.aws.amazon.com/).
2. Certifique-se de que a região selecionada no canto superior direito é **N. Virginia (`us-east-1`)**.
3. No topo do console, clique no ícone do **AWS CloudShell** (`>_`) ao lado da barra de pesquisa.
4. Aguarde o terminal do CloudShell carregar.

### Passo 2: Executar o script de provisionamento

No terminal do CloudShell, execute:

<!-- executor: pular -->
```sh
curl -sS https://raw.githubusercontent.com/labzinho/spark-advanced-performance-demo/main/launch-lab.sh | bash

```

O script realiza de forma automatizada:

- Descoberta da VPC padrão e de uma subnet pública dela.
- Criação do Security Group `lab-spark-sg` (se ainda não existir), liberando as portas `8080` (IDE) e `22` (SSH).
- Lançamento de uma nova instância EC2 `lab-spark-advanced-AAAA-MM-DD_HH_MI_SS` (`t3.large`, sufixo com a data e hora da execução, Ubuntu 24.04, 30 GB gp3). Se a sua conta não aceitar a `t3.large`, o que acontece em contas novas no plano gratuito, o script tenta a `t2.large` e depois a `m7i-flex.large`, também com 2 vCPUs e 8 GB.
- Instalação do Docker e inicialização do container `spark-lab`.
- Espera até a IDE responder, o que leva de **3 a 5 minutos**, e exibição dos links de acesso.

### Passo 3: Acessar a IDE

1. Abra no navegador o link exibido ao final do script: `http://<IP-PUBLICO>:8080`.
2. Use `http://`, e não `https://`. Se a página não abrir, aguarde mais 2 minutos e atualize o navegador.
3. O code-server abre diretamente na IDE, sem solicitar senha.
4. Abra um terminal: menu superior (três linhas horizontais) > **Terminal** > **New Terminal**.

> **Atenção!** Todos os comandos deste laboratório são executados no **terminal do code-server**, na pasta `/home/barbosa/project`, que é onde o terminal já abre. O CloudShell só serve para criar a instância.

### Retomando o laboratório

Parou a instância e quer continuar de onde estava? **Não execute o `launch-lab.sh` novamente:** ele criaria uma instância nova, sem o seu trabalho.

1. No Console AWS (`us-east-1`), acesse **EC2** > **Instances**.
2. Selecione a sua instância **`lab-spark-advanced-<data e hora>`** (se houver mais de uma, a mais recente) e clique em **Instance state** > **Start instance**.
3. Aguarde o status **Running** e copie o novo **Public IPv4 address** (ele muda a cada reinício).
4. Acesse `http://<NOVO_IP_PUBLICO>:8080`. O container reinicia automaticamente, e os seus arquivos — os dados gerados, os Parquets e os scripts — são preservados.

> **Atenção!** O que estava só na memória **não** é preservado: as variáveis do shell `pyspark` (`pedidos`, `medir`...) e as configurações que você alterou com `spark.conf.set`. Ao retomar, abra o `pyspark` de novo (bloco 2.a.1) e execute os blocos **2.c.1** e **3.d.1**, que definem o que todas as seções usam. Cada seção diz se depende de mais algum.

### O que acontece no primeiro boot

O container sobe o **History Server** do Spark (seção 11) e, em segundo plano, prepara os dados: copia os arquivos originais da infobarshop, os mesmos do laboratório intro, e **gera** os dados deste laboratório — 10 milhões de pedidos, 10 milhões de pagamentos e 15 mil clientes, em Parquet, na pasta `dados/infobarshop`. A geração leva de um a dois minutos. Para conferir:

```sh
cat /var/log/lab/carga.log

```

```
[carga] Primeiro boot: preparando os dados do laboratório.
Copiando os dados do curso para /home/barbosa/project/dados...
  pedidos: 25 arquivo(s) copiado(s), 0 já existente(s)
  clientes: 1 arquivo(s) copiado(s), 0 já existente(s)
  pagamentos: 25 arquivo(s) copiado(s), 0 já existente(s)
Gerando os dados sintéticos da infobarshop (cerca de 1 minuto)...
  pedidos: 10.000.000 linhas (22 s)
  pagamentos: 10.000.000 linhas (41 s)
  clientes: 15.001 linhas (43 s)
Dados prontos.
```

A última linha é a que importa: `Dados prontos.` Se ela ainda não apareceu, espere um pouco e repita o `cat`.

> A preparação roda **só no primeiro boot**. Quando a instância é religada, nada é gerado de novo — o que você fez continua lá. Os dados são gerados com sementes fixas: os seus são idênticos aos do roteiro, e as contagens e somas devem bater exatamente.

### Verificando o ambiente

```sh
curl -sS https://raw.githubusercontent.com/labzinho/spark-advanced-performance-demo/main/scripts/check.sh | bash

```

```
Ferramentas
  ✓ Apache Spark 4.3.0
  ✓ Java 21.0.13.1
  ✓ Python 3.12.3
  ✓ IPython 9.19.1 (o interpretador do shell pyspark)
  ✓ pandas 2.3.3 e pyarrow 26.0.1 (as pandas UDFs da seção 9)

Dados da infobarshop
  ✓ preparação do primeiro boot concluída
  ✓ dados/infobarshop/pedidos (481M)
  ✓ dados/infobarshop/pagamentos (478M)
  ✓ dados/infobarshop/clientes (952K)

Spark
  ✓ job de teste: 10.000.000 pedidos, 10.000.000 pagamentos e 15.001 clientes
  ✓ History Server respondendo (porta 18080)
  ! nenhuma aplicação Spark aberta (a Spark UI só existe com o pyspark ou um spark-submit rodando)

O que você já criou
  ! saida/pedidos_fragmentado: ainda não criado — seção 8.b
  ! saida/pedidos_compactado: ainda não criado — seção 8.c
  ! saida/pedidos_por_uf: ainda não criado — seção 8.d
  ! jobs/experimento.py: ainda não criado — seção 11.a
  ! saida/experimento: ainda não criado — seção 11.b
  ! jobs/relatorio_lento.py: ainda não criado — seção 12.a
  ! saida/desafio/relatorio_lento: ainda não criado — seção 12.a
  ! saida/desafio/relatorio_rapido: ainda não criado — seção 12.b

Resultado
  Ambiente pronto.
```

Os avisos (`!`) são esperados neste momento: indicam o que você mesmo vai criar ao longo do roteiro. Guarde este comando. Sempre que uma seção não se comportar como o texto descreve, rode-o: ele diz o que está faltando em vez de deixar você adivinhar.

### Convenções

- **Dois tipos de bloco.** Os blocos marcados como `sh` rodam no **terminal** (bash). Os marcados como `python` rodam **dentro do shell `pyspark`**, que você abre na seção 2.a e reconhece pelo prompt `>>>`. Deixe o `pyspark` aberto num terminal e use um **segundo terminal** para os blocos `sh`: no painel do terminal, o botão **+** abre outro, e o botão de dividir (**Split Terminal**) mostra os dois lado a lado.
- **Rótulos.** Cada bloco de comando começa com um rótulo como `# 3.c.2`: seção 3, subseção c, segundo bloco. O rótulo é um comentário; pode copiá-lo junto.
- **Colando no `pyspark`.** Cole o bloco inteiro e tecle **Enter**. Se o shell mostrar `...` em vez de executar, é porque o bloco termina dentro de um trecho indentado: tecle **Enter** mais uma vez.
- **Saída esperada.** O bloco logo abaixo de um comando, sem rótulo, é a saída que ele produziu numa execução real do laboratório, num container com os mesmos 2 núcleos e 8 GB do seu. No `pyspark`, só o valor da **última linha** de um bloco é exibido automaticamente; o resto aparece porque foi impresso (`print`, `show`, `explain`).
- **Tempos.** Este roteiro mede muito. Os tempos variam de uma execução para outra e de uma máquina para outra. **Na EC2 `t3.large`, espere de duas a três vezes os tempos mostrados aqui**, com os mesmos resultados. Compare a **ordem de grandeza** e a **proporção** entre duas medidas, não os dígitos. A primeira execução de uma consulta costuma ser mais lenta que as seguintes, porque a JVM ainda está compilando o código: por isso o roteiro sempre compara medidas feitas na mesma sessão.
- **Valores que mudam a cada execução:** além dos tempos, os números de stage (`stage 42`) e, quando dois stages rodam em paralelo, a ordem deles, os identificadores de aplicação (`local-1796...`), os sufixos das colunas nos planos (`uf#17`) e os `plan_id`. Os **resultados** — contagens, somas, número de partições e de tasks — devem bater exatamente.
- **Avisos `WARN`.** Algumas operações fazem o Spark imprimir avisos no meio da saída. O roteiro comenta os que importam.
- **`NÃO EXECUTAR!`** Um bloco que começa assim é só para leitura.

**→ Parte 1.** O ambiente está no ar, e os dados estão na pasta. Antes de abri-los: para onde vai o tempo de um job.

---

# Parte 1 — O custo de um job

## 1. Para onde vai o tempo

### 1.a. Um job é tão lento quanto a sua task mais lenta

Relembrando o laboratório intro: uma **ação** dispara um **job**; o job é dividido em **stages** nas fronteiras de **shuffle**; e cada stage roda uma **task** por partição, em paralelo, uma por núcleo disponível. Disso saem as duas regras que guiam todo este roteiro:

1. **Um stage só termina quando a sua última task termina.** Se 199 tasks levam meio segundo e uma leva dez, o stage leva dez, e os núcleos que terminaram antes ficam parados esperando.
2. **Um stage só começa quando o anterior termina.** O tempo do job é a soma dos stages em sequência, e cada fronteira de shuffle é uma parada obrigatória: os dados de todas as tasks precisam ser gravados antes que qualquer task do stage seguinte possa lê-los.

![Linha do tempo de um job em 4 núcleos: no stage 1, três tasks curtas terminam cedo e os núcleos ficam parados enquanto uma task com skew, de 2 milhões de pedidos, continua; depois vem a barreira do shuffle, que grava e lê os dados; só então as quatro tasks do stage 2 começam](diagramas/01a-para-onde-vai-o-tempo.svg)

### 1.b. As sete fontes de custo

| Custo | O que é | Sintoma na Spark UI | Seção |
|---|---|---|---|
| **Leitura** | trazer bytes do disco ou do S3 e decodificá-los | *Input Size* alto; o stage de leitura domina | 3, 8 |
| **Shuffle** | gravar em disco, por chave, tudo o que o stage seguinte vai ler, e ler de volta — pela rede, num cluster | *Shuffle Write* e *Shuffle Read* altos | 4, 5 |
| **Ordenação** | ordenar cada partição, para um sort-merge join ou uma window | operadores `Sort` com tempo alto | 5, 10 |
| **Spill** | a memória da task não basta, e ela despeja parte dos dados em disco | *Spill (Memory)* e *Spill (Disk)* maiores que zero | 7 |
| **Skew** | uma chave concentra os dados, e uma task recebe muito mais que as outras | máximo muito maior que a mediana das tasks | 6 |
| **Excesso de tasks** | milhares de tasks ou de arquivos pequenos: o custo fixo de cada uma vira o tempo todo | tasks de milissegundos, em grande número | 4, 8 |
| **Python** | cada linha atravessa a fronteira entre a JVM e um processo Python | operadores `BatchEvalPython` ou `ArrowEvalPython` | 9 |

Nenhum desses custos é um defeito: shuffle e ordenação são o preço de juntar e agrupar dados distribuídos. O trabalho de quem otimiza é **pagar cada custo uma vez só, no menor volume possível**.

### 1.c. O que está nas suas mãos

| Alavanca | O que ela muda | Seção |
|---|---|---|
| Deixar o AQE trabalhar | o plano se ajusta durante a execução, ao tamanho real dos dados | 4 |
| Escolher a estratégia de join | evitar o shuffle do lado grande, quando o outro lado é pequeno | 5 |
| Tratar o skew | dividir o trabalho da chave pesada entre várias tasks | 6 |
| Guardar um resultado em cache | pagar uma vez por um resultado caro que será reusado | 7 |
| Dimensionar partições e arquivos | tasks nem pequenas demais nem grandes demais | 8 |
| Trocar UDF por função nativa | deixar o trabalho dentro da JVM, onde o Catalyst consegue otimizá-lo | 9 |
| Agregar antes de janelar | reduzir o volume antes das operações caras | 10 |

A regra de ouro vem antes de todas: **meça antes de mudar**. Uma otimização que não aparece na medida não existe.

### 1.d. Dois núcleos, e o que isso esconde

A instância do laboratório tem **2 núcleos**. Isso tem uma consequência que você vai ver várias vezes: com só duas tasks rodando ao mesmo tempo, um núcleo cuida da task gorda enquanto o outro passa por todas as demais, e o tempo total muda pouco. Num cluster com 200 núcleos, as 199 tasks pequenas terminam quase juntas, e o job inteiro espera a gorda. Por isso, além do tempo de relógio, o roteiro mostra **a distribuição das tasks** de cada stage: ela diz como o job se comportaria num cluster de verdade.

### 1.e. O caso deste laboratório

A infobarshop é a mesma loja online do laboratório intro, dois anos depois de muito crescimento. Os dados ficam em `dados/infobarshop`, em Parquet:

| Conjunto | Linhas | Colunas | Observação |
|---|---|---|---|
| `pedidos` | 10.000.000 | `id_pedido`, `produto`, `valor_unitario`, `quantidade`, `data_criacao`, `uf`, `id_cliente` | jan/2024 a jan/2026, com picos em novembro |
| `pagamentos` | 10.000.000 | `id_pedido`, `forma_pagamento`, `valor_pagamento`, `status`, `data_processamento`, `avaliacao_fraude` | um por pedido; 5% de desconto no PIX e no boleto |
| `clientes` | 15.001 | `id`, `nome`, `email`, `interesses`... | os 15 mil do intro, mais o cliente 15001 |

O cliente **15001** é o **Atacadão Barbosa**, de São Paulo: sozinho, ele faz cerca de **20% dos pedidos**. É o tipo de concentração que aparece em dados reais — um grande cliente, um produto campeão, uma data de Black Friday — e que transforma uma consulta inocente numa consulta lenta. Ele é a fonte do *skew* que você vai diagnosticar e tratar.

### 1.f. O que você deve conseguir explicar

1. Por que um stage leva o tempo da sua task mais lenta.
2. Por que cada shuffle é uma parada obrigatória entre dois stages.
3. As sete fontes de custo, e como cada uma aparece na Spark UI.
4. Por que, com 2 núcleos, o tempo de relógio esconde problemas que a distribuição das tasks revela.

---

# Parte 2 — Diagnóstico

## 2. Os dados

### 2.a. Abrindo o `pyspark` com mais memória

No intro, o `pyspark` abria com o padrão da imagem: 1 GB de memória para o driver. Com dez milhões de linhas e cache (seção 7), isso é pouco. No modo local, o driver é também o único executor, e a memória dele é a memória de todas as tasks. A instância tem 8 GB; 3 GB para o Spark deixam folga para o code-server e para os processos Python das UDFs (seção 9):

```sh
# 2.a.1
pyspark --driver-memory 3g

```

```
WARNING: Using incubator modules: jdk.incubator.vector
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /__ / .__/\_,_/_/ /_/\_\   version 4.3.0
      /_/

Using Python version 3.12.3 (main, Dec 15 2026 18:28:39)
Spark context Web UI available at http://localhost:4040
Spark context available as 'sc' (master = local[*], app id = local-1796594891608).
SparkSession available as 'spark'.
```

Confira o que o Spark recebeu:

```python
# 2.a.2
print(spark.conf.get("spark.driver.memory"))
print(spark.sparkContext.defaultParallelism)

```

```
3g
2
```

`defaultParallelism` é o número de núcleos que o Spark vai usar: 2. Ele aparece em vários cálculos internos, como o tamanho das partições de leitura (seção 8.a).

### 2.b. Os arquivos

No segundo terminal:

```sh
# 2.b.1
du -sh dados/infobarshop/*
ls dados/infobarshop/pedidos | head -4
ls dados/infobarshop/pedidos/*.parquet | wc -l

```

```
952K	dados/infobarshop/clientes
478M	dados/infobarshop/pagamentos
481M	dados/infobarshop/pedidos
_SUCCESS
part-00000-a36e8da2-74a0-418d-935e-1fb49d602626-c000.snappy.parquet
part-00001-a36e8da2-74a0-418d-935e-1fb49d602626-c000.snappy.parquet
part-00002-a36e8da2-74a0-418d-935e-1fb49d602626-c000.snappy.parquet
16
```

Cerca de 1 GB, em 16 arquivos Parquet por conjunto. Os identificadores de pedido, longos e aleatórios, respondem por boa parte do tamanho: Parquet comprime bem valores repetidos (`produto`, `uf`), mas não comprime o que é aleatório.

### 2.c. Lendo

```python
# 2.c.1
from pyspark.sql import functions as F
from pyspark.sql import Window

pedidos = spark.read.parquet("dados/infobarshop/pedidos")
pagamentos = spark.read.parquet("dados/infobarshop/pagamentos")
clientes = spark.read.parquet("dados/infobarshop/clientes")
pedidos.printSchema()

```

```
root
 |-- id_pedido: string (nullable = true)
 |-- produto: string (nullable = true)
 |-- valor_unitario: double (nullable = true)
 |-- quantidade: integer (nullable = true)
 |-- data_criacao: timestamp (nullable = true)
 |-- uf: string (nullable = true)
 |-- id_cliente: integer (nullable = true)
```

Parquet guarda o schema no arquivo: não há opções de leitura, nem inferência. Conte as linhas:

```python
# 2.c.2
print(f"{pedidos.count():,} pedidos")
print(f"{pagamentos.count():,} pagamentos")
print(f"{clientes.count():,} clientes")

```

```
10,000,000 pedidos
10,000,000 pagamentos
15,001 clientes
```

As contagens saem em menos de um segundo. Num Parquet, o número de linhas de cada arquivo está nos metadados: o Spark soma os metadados e nem lê os dados.

### 2.d. O cliente que pesa

Quem são os maiores clientes?

```python
# 2.d.1
(pedidos.groupBy("id_cliente").count()
    .join(clientes.select(F.col("id").alias("id_cliente"), "nome"), "id_cliente")
    .orderBy(F.desc("count"))
    .show(5))

```

```
+----------+-------+--------------------+
|id_cliente|  count|                nome|
+----------+-------+--------------------+
|     15001|2000087|    Atacadão Barbosa|
|      9900|    625|   Gabrielly Ribeiro|
|      9554|    621|Pedro Henrique Az...|
|      4275|    618|Vitor Gabriel Cirino|
|      7818|    618|     Henry Gonçalves|
+----------+-------+--------------------+
only showing top 5 rows
```

Quanto o Atacadão representa do total?

```python
# 2.d.2
total = pedidos.count()
do_atacadao = pedidos.filter(F.col("id_cliente") == 15001).count()
print(f"{do_atacadao:,} de {total:,} pedidos: {do_atacadao / total:.1%}")

```

```
2,000,087 de 10,000,000 pedidos: 20.0%
```

Um cliente com 2 milhões de pedidos, e os demais com cerca de 530 cada — o segundo maior tem pouco mais de 600: uma diferença de mais de três mil vezes. Guarde esse número: toda operação que agrupar ou juntar **por cliente** vai mandar os 2 milhões de pedidos dele para uma única task.

### 2.e. O que você deve conseguir explicar

1. Por que o `pyspark` deste laboratório abre com `--driver-memory 3g`, e de onde sai essa memória no modo local.
2. Por que o `count()` de um Parquet não lê os dados.
3. Por que o cliente 15001 é um problema para operações por cliente, e não para operações por produto.

---

## 3. Lendo planos e métricas

> Esta seção usa `pedidos`, `pagamentos` e `F` (2.c.1).

### 3.a. A consulta de referência

O faturamento aprovado por UF e forma de pagamento, juntando pedidos e pagamentos:

```python
# 3.a.1
faturamento = (pedidos
    .join(pagamentos, "id_pedido")
    .filter(F.col("status"))
    .groupBy("uf", "forma_pagamento")
    .agg(F.sum("valor_pagamento").alias("faturamento"),
         F.count("*").alias("pedidos")))

```

Nada foi executado: `faturamento` é um plano. Antes de executá-lo, leia-o.

### 3.b. O plano físico, formatado

```python
# 3.b.1
faturamento.explain("formatted")

```

```
== Physical Plan ==
AdaptiveSparkPlan (15)
+- HashAggregate (14)
   +- Exchange (13)
      +- HashAggregate (12)
         +- Project (11)
            +- SortMergeJoin Inner (10)
               :- Sort (4)
               :  +- Exchange (3)
               :     +- Filter (2)
               :        +- Scan parquet  (1)
               +- Sort (9)
                  +- Exchange (8)
                     +- Project (7)
                        +- Filter (6)
                           +- Scan parquet  (5)

(1) Scan parquet
Output [2]: [id_pedido#0, uf#5]
Batched: true
Location: InMemoryFileIndex [file:/home/barbosa/project/dados/infobarshop/pedidos]
PushedFilters: [IsNotNull(id_pedido)]
ReadSchema: struct<id_pedido:string,uf:string>

(2) Filter
Input [2]: [id_pedido#0, uf#5]
Condition : isnotnull(id_pedido#0)

(3) Exchange
Input [2]: [id_pedido#0, uf#5]
Arguments: hashpartitioning(id_pedido#0, 200), ENSURE_REQUIREMENTS, [plan_id=373]

(4) Sort
Input [2]: [id_pedido#0, uf#5]
Arguments: [id_pedido#0 ASC NULLS FIRST], false, 0

(5) Scan parquet
Output [4]: [id_pedido#7, forma_pagamento#8, valor_pagamento#9, status#10]
Batched: true
Location: InMemoryFileIndex [file:/home/barbosa/project/dados/infobarshop/pagamentos]
PushedFilters: [IsNotNull(status), EqualTo(status,true), IsNotNull(id_pedido)]
ReadSchema: struct<id_pedido:string,forma_pagamento:string,valor_pagamento:double,status:boolean>

(6) Filter
Input [4]: [id_pedido#7, forma_pagamento#8, valor_pagamento#9, status#10]
Condition : ((isnotnull(status#10) AND status#10) AND isnotnull(id_pedido#7))

(7) Project
Output [3]: [id_pedido#7, forma_pagamento#8, valor_pagamento#9]
Input [4]: [id_pedido#7, forma_pagamento#8, valor_pagamento#9, status#10]

(8) Exchange
Input [3]: [id_pedido#7, forma_pagamento#8, valor_pagamento#9]
Arguments: hashpartitioning(id_pedido#7, 200), ENSURE_REQUIREMENTS, [plan_id=374]

(9) Sort
Input [3]: [id_pedido#7, forma_pagamento#8, valor_pagamento#9]
Arguments: [id_pedido#7 ASC NULLS FIRST], false, 0

(10) SortMergeJoin
Left keys [1]: [id_pedido#0]
Right keys [1]: [id_pedido#7]
Join type: Inner
Join condition: None

(11) Project
Output [3]: [uf#5, forma_pagamento#8, valor_pagamento#9]
Input [5]: [id_pedido#0, uf#5, id_pedido#7, forma_pagamento#8, valor_pagamento#9]

(12) HashAggregate
Input [3]: [uf#5, forma_pagamento#8, valor_pagamento#9]
Keys [2]: [uf#5, forma_pagamento#8]
Functions [2]: [partial_sum(valor_pagamento#9), partial_count(1)]
Aggregate Attributes [2]: [sum#115, count#116L]
Results [4]: [uf#5, forma_pagamento#8, sum#117, count#118L]

(13) Exchange
Input [4]: [uf#5, forma_pagamento#8, sum#117, count#118L]
Arguments: hashpartitioning(uf#5, forma_pagamento#8, 200), ENSURE_REQUIREMENTS, [plan_id=381]

(14) HashAggregate
Input [4]: [uf#5, forma_pagamento#8, sum#117, count#118L]
Keys [2]: [uf#5, forma_pagamento#8]
Functions [2]: [sum(valor_pagamento#9), count(1)]
Aggregate Attributes [2]: [sum(valor_pagamento#9)#114, count(1)#113L]
Results [4]: [uf#5, forma_pagamento#8, sum(valor_pagamento#9)#114 AS faturamento#99, count(1)#113L AS pedidos#100L]

(15) AdaptiveSparkPlan
Output [4]: [uf#5, forma_pagamento#8, faturamento#99, pedidos#100L]
Arguments: isFinalPlan=false
```

O modo `formatted` separa o plano em duas partes: no alto, a **árvore** de operadores, numerada; embaixo, os **detalhes** de cada número. Leia a árvore de baixo para cima, que é a ordem em que os dados passam:

![O plano físico da consulta de faturamento, de baixo para cima: Scan parquet de pedidos e de pagamentos, Filter (isnotnull e status), Exchange por id_pedido nos dois lados, Sort, SortMergeJoin, HashAggregate parcial, Exchange por uf e forma_pagamento e HashAggregate final; notas ao lado explicam o pruning de colunas, o filtro antes do join, os dois shuffles e a agregação parcial](diagramas/03a-plano-fisico.svg)

| Operador | O que faz | O que observar |
|---|---|---|
| `Scan parquet` | lê os arquivos | `ReadSchema`: só as colunas usadas são lidas (*column pruning*); `PushedFilters`: filtros entregues ao leitor do Parquet (*predicate pushdown*) |
| `Filter` | descarta linhas | o `status` foi aplicado **antes** do join, no lado dos pagamentos, embora você o tenha escrito depois |
| `Exchange hashpartitioning(id_pedido, 200)` | o shuffle: redistribui as linhas pela chave do join, em 200 partições | é aqui que o custo de rede e disco aparece |
| `Sort` + `SortMergeJoin` | ordena os dois lados pela chave e os percorre juntos | a estratégia de join escolhida (seção 5) |
| `HashAggregate` (`partial_sum`) | agregação parcial, antes do shuffle | reduz o que atravessa o segundo shuffle |
| `Exchange hashpartitioning(uf, forma_pagamento, 200)` | o segundo shuffle, pela chave do agrupamento | |
| `HashAggregate` (`sum`) | agregação final | |
| `AdaptiveSparkPlan isFinalPlan=false` | o plano ainda pode mudar durante a execução | é o AQE (seção 4) |

O otimizador já trabalhou: moveu o filtro para antes do join e cortou as colunas que a consulta não usa. Você escreveu *o quê*; o plano mostra *como*.

### 3.c. As métricas, na Spark UI

Execute a consulta:

```python
# 3.c.1
%time faturamento.orderBy(F.desc("faturamento")).show(5)

```

```
+---+---------------+-------------+-------+
| uf|forma_pagamento|  faturamento|pedidos|
+---+---------------+-------------+-------+
| SP| CARTAO_CREDITO| 2.22175656E9|1560388|
| SP|            PIX|9.983902165E8| 738381|
| RJ| CARTAO_CREDITO|  6.4112365E8| 450350|
| MG| CARTAO_CREDITO|  6.3092495E8| 442943|
| ES| CARTAO_CREDITO|  6.2069908E8| 436198|
+---+---------------+-------------+-------+
only showing top 5 rows
CPU times: user 5.99 ms, sys: 0 ns, total: 5.99 ms
Wall time: 24.1 s
```

Abra a Spark UI, `http://<IP-PUBLICO>:8080/proxy/4040/SQL/`, e clique na consulta mais recente (a imagem abaixo é a da medida da seção 3.d, que executa a mesma consulta). O grafo é o mesmo plano, agora com dados reais: em cada seta, o número de linhas que passou por ela; em cada caixa azul, um trecho do plano que o Spark compilou numa função só (*whole-stage codegen*), com o número dele e o tempo somado de todas as tasks:

<img src="images/03c-spark-ui-sql-metricas.png" width="420" alt="O grafo da consulta de faturamento na aba SQL / DataFrame da Spark UI, de cima para baixo: dois Scan parquet de 10.000.000 de linhas cada; o filtro de status deixa 8.611.543 pagamentos; Exchange, AQEShuffleRead e Sort nos dois lados; o SortMergeJoin produz 8.611.543 linhas, que a agregação parcial reduz a 780; depois de mais um Exchange, a agregação final entrega 60 linhas">

Para ver todas as métricas de cada operador, marque **Show metrics in graph nodes (detailed mode)**: cada caixa vira uma pequena tabela, e os botões de zoom, à direita, ajudam a lê-las. As que mais interessam:

| Métrica | Onde | O que diz |
|---|---|---|
| *number of output rows* | todo operador | quantas linhas saíram dele |
| *size of files read*, *scan time* | `Scan parquet` | quanto foi lido, e em quanto tempo |
| *shuffle bytes written*, *records written* | `Exchange` | o volume do shuffle |
| *spill size*, *peak memory* | `Sort`, `HashAggregate` | se a memória faltou |
| *time in aggregation build* | `HashAggregate` | o custo da agregação |

Siga as setas: 10 milhões de pedidos e 8,6 milhões de pagamentos aprovados entram no join; 8,6 milhões saem; a agregação parcial os reduz a 780 linhas antes do segundo shuffle, e a final, às 60 combinações de UF e forma de pagamento. **O lugar onde o número de linhas cai é o lugar onde o trabalho mais pesado já foi feito.**

### 3.d. Uma função para medir

O `%time` mede o relógio, mas não diz **onde** o tempo foi gasto. A função abaixo executa um DataFrame inteiro e, em seguida, pergunta à própria Spark UI (pela API REST dela, em `localhost:4040/api/v1`) como foram as tasks de cada stage:

```python
# 3.d.1
import json, time, urllib.request

def medir(descricao, df):
    """Executa df inteiro, sem trazer linhas ao driver, e resume as tasks de cada stage."""
    sc = spark.sparkContext
    sc.setJobDescription(descricao)
    inicio = time.time()
    df.write.format("noop").mode("overwrite").save()
    print(f"{descricao}: {time.time() - inicio:.1f} s")
    sc.setJobDescription(None)
    time.sleep(1)
    api = f"http://localhost:4040/api/v1/applications/{sc.applicationId}"
    ler = lambda caminho: json.load(urllib.request.urlopen(api + caminho))
    stages = sorted({s for j in ler("/jobs") if j.get("description") == descricao for s in j["stageIds"]})
    for sid in stages:
        for st in ler(f"/stages/{sid}"):
            if st["status"] == "COMPLETE":
                q = ler(f"/stages/{sid}/{st['attemptId']}/taskSummary?quantiles=0.5,1.0")["executorRunTime"]
                print(f"  stage {sid:3}: {st['numTasks']:4} tasks | mediana {q[0]:5.0f} ms | máximo {q[1]:5.0f} ms")

```

Três ideias que você vai reusar:

- **`setJobDescription`** dá nome aos jobs, como no intro: é por ele que a função encontra os stages da medida, e é por ele que você os encontra na aba **Jobs**.
- **`write.format("noop")`** é um destino que descarta tudo. O Spark executa o plano inteiro, até a última linha, mas não grava nem traz nada para o driver. É a forma justa de medir: `show()` e `take()` param assim que têm linhas suficientes, e `collect()` mede também a transferência para o driver.
- **mediana × máximo**: a mediana diz quanto custa uma task típica; o máximo, quanto o stage esperou pela pior. Quando os dois estão perto, o trabalho está bem dividido.

Meça a consulta de referência:

```python
# 3.d.2
medir("3.d: faturamento", faturamento)

```

```
3.d: faturamento: 16.2 s
  stage  31:    6 tasks | mediana  1503 ms | máximo  1797 ms
  stage  32:    6 tasks | mediana  1300 ms | máximo  1485 ms
  stage  35:   13 tasks | mediana  1248 ms | máximo  1335 ms
  stage  39:    1 tasks | mediana    39 ms | máximo    39 ms
```

Cada linha é um stage: os dois primeiros leem os pedidos e os pagamentos, uma task por partição de leitura; os seguintes fazem o join e a agregação. O do join tem 13 tasks, e não as 200 de `spark.sql.shuffle.partitions`: é o AQE juntando partições, assunto da seção 4. Em todos, as tasks têm durações parecidas — mediana e máximo próximos. É o retrato de uma consulta saudável.

### 3.e. O resumo das tasks, na Spark UI

A mesma informação, com mais detalhe, está na aba **Stages**. Abra o stage com mais tasks da medida anterior e expanda **Summary Metrics**:

![A tabela Summary Metrics do stage do join na Spark UI, com o mínimo, os quartis e o máximo de cada métrica entre as tasks: as durações vão de 0,6 a 2 segundos, todas na mesma ordem de grandeza, e cada task leu cerca de 60 MiB do shuffle](images/03e-spark-ui-stage-resumo.png)

A tabela mostra, para cada métrica, o mínimo, os quartis e o máximo entre as tasks do stage: duração, tempo de GC, bytes lidos do shuffle, spill. **Leia sempre a linha *Duration*, comparando *Median* com *Max*.** É o exame que a seção 6 vai usar para diagnosticar skew.

### 3.f. O que você deve conseguir explicar

1. Como ler um plano físico de baixo para cima, e o que fazem `Scan`, `Exchange`, `Sort`, `SortMergeJoin` e `HashAggregate`.
2. O que são *column pruning* e *predicate pushdown*, e onde aparecem no plano.
3. Onde encontrar, na Spark UI, quantas linhas saíram de cada operador e quanto cada shuffle gravou.
4. Por que medir com `write.format("noop")`, e não com `show()` ou `collect()`.
5. O que a mediana e o máximo das tasks de um stage dizem, juntos.

---

# Parte 3 — As alavancas

## 4. Adaptive Query Execution

> Esta seção usa `pedidos`, `pagamentos` e `F` (2.c.1), e `medir` (3.d.1).

### 4.a. Planejar com o que se sabe, replanejar com o que se vê

O otimizador decide o plano **antes** de ler os dados, com estimativas: o tamanho dos arquivos, e pouco mais. Depois de um filtro ou de uma agregação, ele não sabe quantas linhas sobram. A **Adaptive Query Execution** (AQE), ligada por padrão desde o Spark 3.2, corrige isso: o Spark executa o plano um stage de cada vez e, em cada fronteira de shuffle, **olha o tamanho real** dos dados que acabaram de ser gravados e replaneja o resto. São três ações:

![As três ações da Adaptive Query Execution, que acontecem depois que um stage grava o shuffle e o Spark mede o tamanho real: juntar 200 partições pequenas em uma; trocar o SortMergeJoin planejado, com estimativa de 470 MB, por um BroadcastHashJoin quando o lado medido fica abaixo de 10 MB; e dividir uma partição com skew em três pedaços, replicando o outro lado para cada um](diagramas/04a-aqe.svg)

| Ação | Quando | O que faz | Configuração |
|---|---|---|---|
| **Juntar partições** | depois de todo shuffle | junta partições pequenas vizinhas até um tamanho-alvo | `spark.sql.adaptive.coalescePartitions.enabled` |
| **Trocar o join** | antes de um join | se um lado ficou pequeno, troca o sort-merge por um broadcast | `spark.sql.adaptive.autoBroadcastJoinThreshold` |
| **Dividir o skew** | antes de um sort-merge join | divide uma partição muito maior que as outras em várias tasks | `spark.sql.adaptive.skewJoin.enabled` |

Esta seção mostra as duas primeiras. A terceira é a seção 6.

### 4.b. Juntando partições

Todo shuffle grava, por padrão, `spark.sql.shuffle.partitions` partições:

```python
# 4.b.1
spark.conf.get("spark.sql.shuffle.partitions")

```

```
'200'
```

São 200, um número fixo, pensado para clusters médios e escolhido muito antes de o AQE existir. Para contar pedidos por UF, o stage depois do shuffle recebe 20 chaves distribuídas em 200 partições: 180 delas vazias, todas com uma task para agendar. Desligue o AQE e meça:

```python
# 4.b.2
spark.conf.set("spark.sql.adaptive.enabled", "false")
medir("4.b: sem AQE", pedidos.groupBy("uf").count())

```

```
4.b: sem AQE: 1.8 s
  stage  40:    6 tasks | mediana   230 ms | máximo   292 ms
  stage  41:  200 tasks | mediana     1 ms | máximo    57 ms
```

Agora com o AQE, o padrão:

```python
# 4.b.3
spark.conf.set("spark.sql.adaptive.enabled", "true")
medir("4.b: com AQE", pedidos.groupBy("uf").count())

```

```
4.b: com AQE: 0.6 s
  stage  42:    6 tasks | mediana   172 ms | máximo   272 ms
  stage  44:    1 tasks | mediana     2 ms | máximo     2 ms
```

Mesmo resultado, com 200 tasks a menos: o AQE viu que o shuffle gravou poucos bytes e juntou tudo em uma partição. O tamanho-alvo é `spark.sql.adaptive.advisoryPartitionSizeInBytes`, 64 MB por padrão. Com o AQE ligado, o `shuffle.partitions` vira um **teto**: o número de partições com que o shuffle grava, e que o AQE depois reduz.

> **Atenção!** O primeiro bloco, sem o AQE, é também o primeiro desta seção a ler os pedidos: parte da diferença de tempo é aquecimento da JVM. O número de tasks, não: ele é o efeito do AQE, e é ele que pesa quando cada task custa uma ida e volta pela rede num cluster.

### 4.c. Trocando o join durante a execução

Os pagamentos suspeitos — marcados como fraude, com *score* de pelo menos 0,95 — são poucos. Mas o Spark não sabe disso antes de filtrar:

```python
# 4.c.1
suspeitos = pagamentos.filter(F.col("avaliacao_fraude.fraude") & (F.col("avaliacao_fraude.score") >= 0.95))
suspeitos_por_uf = (pedidos.join(suspeitos, "id_pedido")
                    .groupBy("uf").count()
                    .orderBy(F.desc("count")))
suspeitos_por_uf.explain()

```

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Sort [count#162L DESC NULLS LAST], true, 0
   +- Exchange rangepartitioning(count#162L DESC NULLS LAST, 200), ENSURE_REQUIREMENTS, [plan_id=1008]
      +- HashAggregate(keys=[uf#5], functions=[count(1)])
         +- Exchange hashpartitioning(uf#5, 200), ENSURE_REQUIREMENTS, [plan_id=1005]
            +- HashAggregate(keys=[uf#5], functions=[partial_count(1)])
               +- Project [uf#5]
                  +- SortMergeJoin [id_pedido#0], [id_pedido#7], Inner
                     :- Sort [id_pedido#0 ASC NULLS FIRST], false, 0
                     :  +- Exchange hashpartitioning(id_pedido#0, 200), ENSURE_REQUIREMENTS, [plan_id=997]
                     :     +- Filter isnotnull(id_pedido#0)
                     :        +- FileScan parquet [id_pedido#0,uf#5] Batched: true, DataFilters: [isnotnull(id_pedido#0)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pedidos], PartitionFilters: [], PushedFilters: [IsNotNull(id_pedido)], ReadSchema: struct<id_pedido:string,uf:string>
                     +- Sort [id_pedido#7 ASC NULLS FIRST], false, 0
                        +- Exchange hashpartitioning(id_pedido#7, 200), ENSURE_REQUIREMENTS, [plan_id=998]
                           +- Project [id_pedido#7]
                              +- Filter ((((isnotnull(avaliacao_fraude#12.fraude) AND isnotnull(avaliacao_fraude#12.score)) AND avaliacao_fraude#12.fraude) AND (avaliacao_fraude#12.score >= 0.95)) AND isnotnull(id_pedido#7))
                                 +- FileScan parquet [id_pedido#7,avaliacao_fraude#12] Batched: true, DataFilters: [isnotnull(avaliacao_fraude#12.fraude), isnotnull(avaliacao_fraude#12.score), avaliacao_fraude#12..., Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pagamentos], PartitionFilters: [], PushedFilters: [IsNotNull(avaliacao_fraude.fraude), IsNotNull(avaliacao_fraude.score), EqualTo(avaliacao_fraude...., ReadSchema: struct<id_pedido:string,avaliacao_fraude:struct<fraude:boolean,score:double>>
```

O plano inicial usa `SortMergeJoin`: o otimizador só conhece o tamanho dos arquivos de pagamentos, cerca de 470 MB, muito acima do limite para um broadcast. Execute e peça o plano de novo:

```python
# 4.c.2
resultado = suspeitos_por_uf.collect()
print(resultado[:3])
suspeitos_por_uf.explain()

```

```
[Row(uf='SP', count=12114), Row(uf='RJ', count=3446), Row(uf='MG', count=3416)]
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage 5
   +- *(5) Sort [count#162L DESC NULLS LAST], true, 0
      +- AQEShuffleRead coalesced
         +- ShuffleQueryStage 4
            +- Exchange rangepartitioning(count#162L DESC NULLS LAST, 200), ENSURE_REQUIREMENTS, [plan_id=1272]
               +- *(4) HashAggregate(keys=[uf#5], functions=[count(1)])
                  +- AQEShuffleRead coalesced
                     +- ShuffleQueryStage 3
                        +- Exchange hashpartitioning(uf#5, 200), ENSURE_REQUIREMENTS, [plan_id=1238]
                           +- *(3) HashAggregate(keys=[uf#5], functions=[partial_count(1)])
                              +- *(3) Project [uf#5]
                                 +- *(3) BroadcastHashJoin [id_pedido#0], [id_pedido#7], Inner, BuildRight, false, false
                                    :- AQEShuffleRead local
                                    :  +- ShuffleQueryStage 0
                                    :     +- Exchange hashpartitioning(id_pedido#0, 200), ENSURE_REQUIREMENTS, [plan_id=1047]
                                    :        +- *(1) Filter isnotnull(id_pedido#0)
                                    :           +- *(1) ColumnarToRow
                                    :              +- FileScan parquet [id_pedido#0,uf#5] Batched: true, DataFilters: [isnotnull(id_pedido#0)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pedidos], PartitionFilters: [], PushedFilters: [IsNotNull(id_pedido)], ReadSchema: struct<id_pedido:string,uf:string>
                                    +- BroadcastQueryStage 2
                                       +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, true]),false), [plan_id=1176]
                                          +- AQEShuffleRead local
                                             +- ShuffleQueryStage 1
                                                +- Exchange hashpartitioning(id_pedido#7, 200), ENSURE_REQUIREMENTS, [plan_id=1066]
                                                   +- *(2) Project [id_pedido#7]
                                                      +- *(2) Filter ((((isnotnull(avaliacao_fraude#12.fraude) AND isnotnull(avaliacao_fraude#12.score)) AND avaliacao_fraude#12.fraude) AND (avaliacao_fraude#12.score >= 0.95)) AND isnotnull(id_pedido#7))
                                                         +- *(2) ColumnarToRow
                                                            +- FileScan parquet [id_pedido#7,avaliacao_fraude#12] Batched: true, DataFilters: [isnotnull(avaliacao_fraude#12.fraude), isnotnull(avaliacao_fraude#12.score), avaliacao_fraude#12..., Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pagamentos], PartitionFilters: [], PushedFilters: [IsNotNull(avaliacao_fraude.fraude), IsNotNull(avaliacao_fraude.score), EqualTo(avaliacao_fraude...., ReadSchema: struct<id_pedido:string,avaliacao_fraude:struct<fraude:boolean,score:double>>
+- == Initial Plan ==
   Sort [count#162L DESC NULLS LAST], true, 0
   +- Exchange rangepartitioning(count#162L DESC NULLS LAST, 200), ENSURE_REQUIREMENTS, [plan_id=1008]
      +- HashAggregate(keys=[uf#5], functions=[count(1)])
         +- Exchange hashpartitioning(uf#5, 200), ENSURE_REQUIREMENTS, [plan_id=1005]
            +- HashAggregate(keys=[uf#5], functions=[partial_count(1)])
               +- Project [uf#5]
                  +- SortMergeJoin [id_pedido#0], [id_pedido#7], Inner
                     :- Sort [id_pedido#0 ASC NULLS FIRST], false, 0
                     :  +- Exchange hashpartitioning(id_pedido#0, 200), ENSURE_REQUIREMENTS, [plan_id=997]
                     :     +- Filter isnotnull(id_pedido#0)
                     :        +- FileScan parquet [id_pedido#0,uf#5] Batched: true, DataFilters: [isnotnull(id_pedido#0)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pedidos], PartitionFilters: [], PushedFilters: [IsNotNull(id_pedido)], ReadSchema: struct<id_pedido:string,uf:string>
                     +- Sort [id_pedido#7 ASC NULLS FIRST], false, 0
                        +- Exchange hashpartitioning(id_pedido#7, 200), ENSURE_REQUIREMENTS, [plan_id=998]
                           +- Project [id_pedido#7]
                              +- Filter ((((isnotnull(avaliacao_fraude#12.fraude) AND isnotnull(avaliacao_fraude#12.score)) AND avaliacao_fraude#12.fraude) AND (avaliacao_fraude#12.score >= 0.95)) AND isnotnull(id_pedido#7))
                                 +- FileScan parquet [id_pedido#7,avaliacao_fraude#12] Batched: true, DataFilters: [isnotnull(avaliacao_fraude#12.fraude), isnotnull(avaliacao_fraude#12.score), avaliacao_fraude#12..., Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pagamentos], PartitionFilters: [], PushedFilters: [IsNotNull(avaliacao_fraude.fraude), IsNotNull(avaliacao_fraude.score), EqualTo(avaliacao_fraude...., ReadSchema: struct<id_pedido:string,avaliacao_fraude:struct<fraude:boolean,score:double>>
```

O `collect()` executa **este** DataFrame por inteiro. Um `show()` não serviria: ele executa outro plano, com um limite de linhas, e deixaria o plano de `suspeitos_por_uf` intocado. Depois da execução, o `explain` mostra dois planos: o **Final Plan**, o que de fato rodou, e o **Initial Plan**, o que foi planejado. No final, o join virou `BroadcastHashJoin`: quando o shuffle dos suspeitos terminou, o AQE viu que eles cabiam folgadamente no limite e trocou a estratégia. Repare também nos `AQEShuffleRead`: `coalesced` é a junção de partições da seção 4.b, e `local` é o join lendo o shuffle que já tinha sido gravado, sem redistribuí-lo de novo.

### 4.d. O que você deve conseguir explicar

1. Por que o otimizador escolhe planos piores do que poderia, e o que o AQE faz a respeito.
2. As três ações do AQE e em que momento cada uma acontece.
3. O papel de `spark.sql.shuffle.partitions` com o AQE ligado e desligado.
4. Como ler o *Final Plan* e o *Initial Plan* de um `explain` feito depois da execução.

---

## 5. Joins

> Esta seção usa `pedidos`, `pagamentos`, `clientes` e `F` (2.c.1), e `medir` (3.d.1).

### 5.a. As três estratégias

Para juntar duas tabelas distribuídas, as linhas com a mesma chave precisam se encontrar na mesma task. Há duas formas de garantir isso: mandar **uma cópia inteira** da tabela pequena para todas as tasks, ou **redistribuir as duas** pela chave.

![Comparação de estratégias de join. No broadcast hash join, os clientes, com menos de 1 MB, são coletados no driver e copiados para cada partição de pedidos, que não sai do lugar. No sort-merge join, as partições de pedidos e de clientes são todas redistribuídas pela chave e ordenadas em cada partição de destino. Uma nota explica o shuffle hash join](diagramas/05a-estrategias-de-join.svg)

| Estratégia | Como funciona | Shuffle | Quando o Spark escolhe |
|---|---|---|---|
| **Broadcast hash join** | o lado pequeno é coletado, transformado numa tabela hash e enviado inteiro a cada executor; o lado grande é lido sem sair do lugar | **nenhum** | um lado menor que `spark.sql.autoBroadcastJoinThreshold` (10 MB) |
| **Sort-merge join** | os dois lados são redistribuídos pela chave; cada partição é ordenada e percorrida junto com a do outro lado | os dois lados | o padrão para duas tabelas grandes; funciona com qualquer volume, porque a ordenação transborda para o disco |
| **Shuffle hash join** | os dois lados são redistribuídos; em cada partição, o lado menor vira uma tabela hash | os dois lados | quando pedido por *hint*, ou quando o Spark julga que o lado menor cabe na memória de cada partição |

### 5.b. O broadcast automático

Os clientes ocupam menos de 1 MB em disco, muito abaixo do limite:

```python
# 5.b.1
print(spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))
por_cliente = (pedidos.join(clientes, pedidos.id_cliente == clientes.id)
               .groupBy("nome").agg(F.sum("valor_unitario").alias("valor")))
por_cliente.explain()

```

```
10485760b
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[nome#19], functions=[sum(valor_unitario#2)])
   +- Exchange hashpartitioning(nome#19, 200), ENSURE_REQUIREMENTS, [plan_id=1332]
      +- HashAggregate(keys=[nome#19], functions=[partial_sum(valor_unitario#2)])
         +- Project [valor_unitario#2, nome#19]
            +- BroadcastHashJoin [cast(id_cliente#6 as bigint)], [id#17L], Inner, BuildRight, false, false
               :- Filter isnotnull(id_cliente#6)
               :  +- FileScan parquet [valor_unitario#2,id_cliente#6] Batched: true, DataFilters: [isnotnull(id_cliente#6)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pedidos], PartitionFilters: [], PushedFilters: [IsNotNull(id_cliente)], ReadSchema: struct<valor_unitario:double,id_cliente:int>
               +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, bigint, false]),false), [plan_id=1327]
                  +- Filter isnotnull(id#17L)
                     +- FileScan parquet [id#17L,nome#19] Batched: true, DataFilters: [isnotnull(id#17L)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/clientes], PartitionFilters: [], PushedFilters: [IsNotNull(id)], ReadSchema: struct<id:bigint,nome:string>
```

O limite é de 10485760 bytes, 10 MB. O plano usa `BroadcastHashJoin`, com `BroadcastExchange` do lado dos clientes, e nenhum `Exchange` do lado dos pedidos antes do join: os 10 milhões de pedidos não saem do lugar. Meça:

```python
# 5.b.2
medir("5.b: broadcast", por_cliente)

```

```
5.b: broadcast: 2.1 s
  stage  61:    1 tasks | mediana    16 ms | máximo    16 ms
  stage  62:    6 tasks | mediana   504 ms | máximo   973 ms
  stage  64:    1 tasks | mediana    43 ms | máximo    43 ms
```

### 5.c. Sem o broadcast

Agora desligue o broadcast automático, como se os clientes fossem grandes:

```python
# 5.c.1
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
sem_broadcast = (pedidos.join(clientes, pedidos.id_cliente == clientes.id)
                 .groupBy("nome").agg(F.sum("valor_unitario").alias("valor")))
medir("5.c: sort-merge", sem_broadcast)

```

```
5.c: sort-merge: 4.8 s
  stage  65:    1 tasks | mediana    82 ms | máximo    82 ms
  stage  66:    6 tasks | mediana   528 ms | máximo   894 ms
  stage  69:    2 tasks | mediana  2733 ms | máximo  2733 ms
  stage  73:    1 tasks | mediana    24 ms | máximo    24 ms
```

Mais stages e mais tempo: os 10 milhões de pedidos foram redistribuídos e ordenados para encontrar 15 mil clientes. Um *hint* pede a estratégia explicitamente, mesmo com o limite desligado:

```python
# 5.c.2
com_hint = (pedidos.join(F.broadcast(clientes), pedidos.id_cliente == clientes.id)
            .groupBy("nome").agg(F.sum("valor_unitario").alias("valor")))
medir("5.c: hint de broadcast", com_hint)
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

```

```
5.c: hint de broadcast: 1.3 s
  stage  74:    1 tasks | mediana    11 ms | máximo    11 ms
  stage  75:    6 tasks | mediana   387 ms | máximo   401 ms
  stage  77:    1 tasks | mediana    29 ms | máximo    29 ms
```

O *hint* vence a configuração. Use-o quando você sabe algo que o otimizador não sabe — por exemplo, que um filtro deixa uma tabela grande muito pequena —, mas com cuidado: o lado transmitido precisa caber na memória do driver e de cada executor. Um broadcast de alguns GB derruba a aplicação.

### 5.d. Quando os dois lados são grandes

Pedidos e pagamentos têm 10 milhões de linhas cada: não há o que transmitir. O padrão é o sort-merge:

```python
# 5.d.1
total_pago = pedidos.join(pagamentos, "id_pedido").agg(F.sum("valor_pagamento").alias("total"))
medir("5.d: sort-merge", total_pago)

```

```
5.d: sort-merge: 13.8 s
  stage  78:    6 tasks | mediana  1183 ms | máximo  1220 ms
  stage  79:    6 tasks | mediana  1054 ms | máximo  1415 ms
  stage  82:   13 tasks | mediana  1103 ms | máximo  1291 ms
  stage  86:    1 tasks | mediana     4 ms | máximo     4 ms
```

O *hint* `shuffle_hash` troca a ordenação por uma tabela hash em cada partição:

```python
# 5.d.2
total_pago_hash = (pedidos.join(pagamentos.hint("shuffle_hash"), "id_pedido")
                   .agg(F.sum("valor_pagamento").alias("total")))
medir("5.d: shuffle hash", total_pago_hash)

```

```
5.d: shuffle hash: 9.0 s
  stage  87:    6 tasks | mediana  1047 ms | máximo  1098 ms
  stage  88:    6 tasks | mediana   951 ms | máximo  1044 ms
  stage  91:   13 tasks | mediana   509 ms | máximo   589 ms
  stage  95:    1 tasks | mediana     4 ms | máximo     4 ms
```

Sem a ordenação, o join fica mais rápido. Por que, então, o Spark não o usa sempre? Porque a tabela hash de cada partição precisa caber inteira na memória da task, e, se não couber, a task falha. O sort-merge transborda para o disco e termina, mais devagar, com qualquer volume. O padrão (`spark.sql.join.preferSortMergeJoin=true`) escolhe o seguro; o *hint* é para quem mediu.

### 5.e. O que você deve conseguir explicar

1. As três estratégias de join, e quantos shuffles cada uma faz.
2. Como reconhecer cada uma no plano físico.
3. Quando usar o *hint* de broadcast, e o risco dele.
4. Por que o Spark prefere o sort-merge ao shuffle hash, mesmo quando o segundo é mais rápido.

---

## 6. Skew

> Esta seção usa `pedidos`, `clientes` e `F` (2.c.1), e `medir` (3.d.1).

### 6.a. O sintoma

Na seção 2.d você viu que o Atacadão tem 2 milhões de pedidos. Num join por `id_cliente`, o shuffle manda todas as linhas de uma mesma chave para a mesma partição:

![Gráfico de barras com o número de linhas em cada partição do shuffle de um join por id_cliente: quinze barras baixas, de cerca de 50 mil pedidos, e uma barra muito alta, a do cliente 15001, com 2 milhões. Ao lado, num cluster com 200 núcleos, 199 tasks curtas e uma task muitas vezes mais longa, que segura o stage](diagramas/06a-skew.svg)

Para ver o skew sem nada que o esconda, desligue três coisas: o broadcast, para forçar o join com shuffle; a junção de partições do AQE, para ver as 200 partições como elas são; e o tratamento de skew do AQE, para ver o problema sem o remédio:

```python
# 6.a.1
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")

def valor_por_cliente(p, c):
    return (p.join(c, p.id_cliente == c.id)
            .groupBy("nome").agg(F.sum("valor_unitario").alias("valor")))

medir("6.a: join com skew", valor_por_cliente(pedidos, clientes))

```

```
6.a: join com skew: 6.6 s
  stage  96:    1 tasks | mediana    33 ms | máximo    33 ms
  stage  97:    6 tasks | mediana   452 ms | máximo   481 ms
  stage 100:  200 tasks | mediana    24 ms | máximo   784 ms
  stage 104:  200 tasks | mediana     3 ms | máximo    59 ms
```

Olhe o primeiro stage com 200 tasks, o do join: a mediana fica em dezenas de milissegundos, e o máximo é dezenas de vezes maior. Essa task é a partição que recebeu a chave 15001: os 2 milhões de pedidos do Atacadão, contra cerca de 50 mil de cada uma das outras. Na Spark UI, abra esse stage na aba **Stages**:

![A tabela Summary Metrics do stage do join com skew: na linha Duration, a mediana é de 32 ms e o máximo de 0,9 s; na linha Shuffle Read Size / Records, a mediana é de 39.839 registros e o máximo, a partição do Atacadão, de 2.041.021](images/06a-spark-ui-skew.png)

Na tabela *Summary Metrics*, a linha *Duration* mostra a mesma coisa, e a linha *Shuffle Read Size / Records* mostra a causa: uma task leu muito mais registros que a mediana.

Com 2 núcleos, o tempo total quase não sofre (seção 1.d). Faça a conta para um cluster: com 200 núcleos, as 199 tasks pequenas terminariam em dezenas de milissegundos, e o stage esperaria dezenas de vezes mais pela última. **O stage seria tão lento quanto a task do Atacadão**, por mais máquinas que você acrescentasse. E há um risco pior que a lentidão: se a partição pesada não couber na memória de uma task, ela transborda para o disco ou falha.

### 6.b. O AQE divide a partição

Ligue o tratamento de skew. Ele age quando uma partição é, ao mesmo tempo, maior que `skewedPartitionThresholdInBytes` (256 MB por padrão) e 5 vezes maior que a mediana. Os dados do laboratório são pequenos para esses limiares de produção: a partição do Atacadão fica bem abaixo dos 256 MB. Por isso, baixe os limiares para 1 MB e veja o mecanismo funcionar:

```python
# 6.b.1
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1m")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1m")
medir("6.b: AQE skew join", valor_por_cliente(pedidos, clientes))

```

```
6.b: AQE skew join: 6.3 s
  stage 105:    1 tasks | mediana    34 ms | máximo    34 ms
  stage 106:    6 tasks | mediana   442 ms | máximo   460 ms
  stage 109:  205 tasks | mediana    23 ms | máximo   220 ms
  stage 113:  200 tasks | mediana     3 ms | máximo    54 ms
```

O stage do join ganhou algumas tasks, e o máximo caiu a uma fração do anterior: o AQE dividiu a partição do Atacadão em pedaços e **replicou** a partição correspondente do outro lado — a linha do cliente 15001 — para cada pedaço. Na aba **SQL / DataFrame**, o operador aparece como `SortMergeJoin(skew=true)`, e a leitura do lado dos pedidos, como `AQEShuffleRead skewed`.

### 6.c. Por que o `groupBy` não sofre

Agrupe os pedidos por cliente, com o mesmo cliente gigante:

```python
# 6.c.1
medir("6.c: groupBy por cliente", pedidos.groupBy("id_cliente").agg(F.sum("valor_unitario")))

```

```
6.c: groupBy por cliente: 1.0 s
  stage 114:    6 tasks | mediana   154 ms | máximo   215 ms
  stage 116:  200 tasks | mediana     1 ms | máximo    41 ms
```

A task mais lenta do stage depois do shuffle leva poucas dezenas de milissegundos, uma fração da task gorda do join. A diferença está na **agregação parcial** (seção 3.b): antes do shuffle, cada task de leitura já soma os pedidos de cada cliente que encontrou. Os 2 milhões de pedidos do Atacadão chegam ao shuffle como 6 linhas, uma por task de leitura. O skew só dói nas operações que precisam de **todas as linhas** da chave do outro lado do shuffle: joins, window functions (seção 10) e agregações que não podem ser parciais, como `collect_list`.

### 6.d. *Salting*: o remédio manual

Nem todo skew é de sort-merge join, e nem todo Spark tem o AQE. O remédio clássico é o ***salting***: acrescentar à chave um número aleatório — o "sal" —, de modo que a chave pesada se espalhe por várias partições.

![Salting: os 2 milhões de pedidos do cliente 15001 recebem um sal de 0 a 7 e se dividem em 8 grupos de cerca de 250 mil; a linha do cliente é replicada 8 vezes, uma com cada sal; cada par com o mesmo sal se encontra numa task diferente](diagramas/06b-salting.svg)

Do lado grande, cada pedido recebe um sal de 0 a 7. Do lado pequeno, cada cliente é **replicado** 8 vezes, uma com cada sal, para que todo pedido encontre o seu cliente:

```python
# 6.d.1
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")
N = 8
pedidos_sal = pedidos.withColumn("sal", (F.rand(42) * N).cast("int"))
clientes_sal = clientes.withColumn("sal", F.explode(F.sequence(F.lit(0), F.lit(N - 1))))
com_sal = (pedidos_sal.join(clientes_sal,
                            (pedidos_sal.id_cliente == clientes_sal.id) & (pedidos_sal.sal == clientes_sal.sal))
           .groupBy("nome").agg(F.sum("valor_unitario").alias("valor")))
medir("6.d: salting", com_sal)

```

```
6.d: salting: 9.3 s
  stage 117:    6 tasks | mediana   541 ms | máximo   675 ms
  stage 118:    1 tasks | mediana   102 ms | máximo   102 ms
  stage 121:  200 tasks | mediana    44 ms | máximo   306 ms
  stage 125:  200 tasks | mediana     6 ms | máximo    43 ms
```

O máximo caiu, como com o AQE: os pedidos do Atacadão agora se dividem entre 8 chaves. O preço está nos clientes, 8 vezes maiores, e numa coluna a mais no shuffle. Com 2 núcleos, esse preço pesou mais que o ganho, e o tempo total piorou; num cluster, a task do Atacadão ficaria 8 vezes mais curta, e é ela que segura o stage. O resultado é o mesmo:

```python
# 6.d.2
com_sal.orderBy(F.desc("valor")).show(3)

```

```
+----------------+------------+
|            nome|       valor|
+----------------+------------+
|Atacadão Barbosa|2.02280862E9|
| Larissa Costela|   2702260.0|
|  Cecilia Barros|   2690180.0|
+----------------+------------+
only showing top 3 rows
```

### 6.e. De volta ao padrão

```python
# 6.e.1
for chave in ["spark.sql.autoBroadcastJoinThreshold",
              "spark.sql.adaptive.coalescePartitions.enabled",
              "spark.sql.adaptive.skewJoin.enabled",
              "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
              "spark.sql.adaptive.advisoryPartitionSizeInBytes"]:
    spark.conf.unset(chave)

```

### 6.f. O que você deve conseguir explicar

1. Como diagnosticar skew na Spark UI, e por que o tempo de relógio com 2 núcleos não basta.
2. Por que o skew limita o ganho de acrescentar máquinas ao cluster.
3. Como o AQE trata o skew num sort-merge join, e quando ele age.
4. Por que um `groupBy` com a mesma chave pesada não sofre.
5. Como funciona o *salting*, e qual o preço dele.

---

## 7. Cache

> Esta seção usa `pedidos`, `pagamentos` e `F` (2.c.1), e `medir` (3.d.1).

### 7.a. O mesmo trabalho, duas vezes

Os pagamentos recusados serão analisados de dois jeitos, por UF e por produto. Os dois partem do mesmo join de 10 milhões com 10 milhões:

```python
# 7.a.1
recusados = (pedidos.join(pagamentos, "id_pedido")
             .filter(~F.col("status"))
             .select("id_pedido", "produto", "uf", "id_cliente", "forma_pagamento", "valor_pagamento"))
medir("7.a: recusados por UF", recusados.groupBy("uf").count())
medir("7.a: recusados por produto", recusados.groupBy("produto").count())

```

```
7.a: recusados por UF: 8.7 s
  stage 135:    6 tasks | mediana  1213 ms | máximo  1236 ms
  stage 136:    6 tasks | mediana   375 ms | máximo   469 ms
  stage 139:    8 tasks | mediana  1119 ms | máximo  1206 ms
  stage 143:    1 tasks | mediana     7 ms | máximo     7 ms
7.a: recusados por produto: 8.5 s
  stage 144:    6 tasks | mediana   390 ms | máximo   531 ms
  stage 145:    6 tasks | mediana  1128 ms | máximo  1207 ms
  stage 148:    8 tasks | mediana   991 ms | máximo  1002 ms
  stage 152:    1 tasks | mediana     1 ms | máximo     1 ms
```

DataFrames não guardam resultados: cada ação executa o plano desde a leitura. As duas medidas pagaram o join inteiro.

### 7.b. Guardando o resultado

`cache()` pede ao Spark que guarde o DataFrame na memória **da próxima vez** que ele for calculado. Como tudo no Spark, é preguiçoso: a primeira ação paga o cálculo e grava; as seguintes leem da memória.

```python
# 7.b.1
recusados.cache()
medir("7.b: materializa o cache", recusados)
medir("7.b: recusados por UF", recusados.groupBy("uf").count())
medir("7.b: recusados por produto", recusados.groupBy("produto").count())

```

```
7.b: materializa o cache: 12.9 s
  stage 153:    6 tasks | mediana  1512 ms | máximo  1629 ms
  stage 154:    6 tasks | mediana   436 ms | máximo   610 ms
  stage 157:  200 tasks | mediana    48 ms | máximo   197 ms
  stage 160:  200 tasks | mediana     1 ms | máximo    58 ms
7.b: recusados por UF: 1.4 s
  stage 163:  200 tasks | mediana     5 ms | máximo    92 ms
  stage 167:    1 tasks | mediana    21 ms | máximo    21 ms
7.b: recusados por produto: 1.2 s
  stage 170:  200 tasks | mediana     5 ms | máximo    53 ms
  stage 174:    1 tasks | mediana    29 ms | máximo    29 ms
```

A materialização custou mais que uma consulta sem cache, e cada consulta seguinte ficou muitas vezes mais rápida. A conta fecha a partir da segunda reutilização. Na Spark UI, a aba **Storage** mostra o que está guardado:

![A aba Storage da Spark UI com o DataFrame recusados em cache: nível de armazenamento Disk Memory Deserialized 1x Replicated, partições em cache e tamanho em memória](images/07b-spark-ui-storage.png)

O mesmo, no shell:

```python
# 7.b.2
print(recusados.storageLevel)

```

```
Disk Memory Deserialized 1x Replicated
```

O nível padrão de `cache()` num DataFrame é `MEMORY_AND_DISK`, que o Spark imprime assim: disco e memória, objetos desserializados, uma cópia. O que não couber na memória vai para o disco, em vez de ser recalculado.

### 7.c. O cache que não paga

E guardar os próprios pedidos, que todas as consultas leem?

```python
# 7.c.1
medir("7.c: produtos, do Parquet", pedidos.groupBy("produto").count())
pedidos.cache()
medir("7.c: materializa os pedidos", pedidos)
medir("7.c: produtos, do cache", pedidos.groupBy("produto").count())

```

```
7.c: produtos, do Parquet: 0.5 s
  stage 175:    6 tasks | mediana   174 ms | máximo   182 ms
  stage 177:    1 tasks | mediana     1 ms | máximo     1 ms
7.c: materializa os pedidos: 12.1 s
  stage 178:    6 tasks | mediana  4158 ms | máximo  4465 ms
7.c: produtos, do cache: 0.9 s
  stage 179:    6 tasks | mediana   275 ms | máximo   388 ms
  stage 181:    1 tasks | mediana     1 ms | máximo     1 ms
```

Nenhum ganho, e uma materialização cara. O Parquet já é um formato colunar e comprimido: para contar por produto, o Spark leu uma coluna só. O cache guardou **as sete**, ocupando memória que faria falta a outras operações. Libere os dois:

```python
# 7.c.2
pedidos.unpersist()
recusados.unpersist()
print(pedidos.storageLevel)

```

```
Serialized 1x Replicated
```

Sem `Disk` nem `Memory`, é o nível `NONE`: os pedidos não estão mais guardados.

### 7.d. Quando usar

![Duas linhas do tempo. Sem cache, as consultas por UF e por produto refazem a leitura, o join e o filtro antes de agregar. Com cache, a primeira ação faz a leitura, o join e o filtro e grava o resultado no cache; as consultas por UF e por produto só leem do cache e agregam](diagramas/07a-cache.svg)

| Nível | Onde fica | Quando usar |
|---|---|---|
| `MEMORY_AND_DISK` | memória, e o excedente em disco | o padrão de `cache()`: na dúvida, este |
| `MEMORY_ONLY` | só memória; o que não couber é recalculado | resultados pequenos, em memória folgada |
| `DISK_ONLY` | só disco local | resultados muito caros de recalcular e grandes demais para a memória |

Os outros níveis estão em `pyspark.StorageLevel` e são usados com `df.persist(nivel)`. Três critérios valem mais que o nível:

1. **Cache paga quando o resultado é caro e reusado**: um join, uma agregação pesada, uma leitura de CSV ou JSON. Não paga para uma leitura de Parquet usada uma vez.
2. **Guarde o menor DataFrame possível**: filtre e selecione as colunas antes do `cache()`, como em `recusados`.
3. **Libere com `unpersist()`** quando terminar. A memória de cache é a mesma das tasks: cache esquecido vira spill nas consultas seguintes.

### 7.e. O que você deve conseguir explicar

1. Por que um DataFrame recalcula tudo a cada ação, e o que o `cache()` muda.
2. Por que a primeira ação depois de um `cache()` fica mais lenta.
3. Por que guardar uma tabela Parquet em cache pode não trazer ganho nenhum.
4. Os três critérios para decidir o que guardar.

---

## 8. Partições e arquivos

> Esta seção usa `pedidos` e `F` (2.c.1), e `medir` (3.d.1).

### 8.a. Quantas partições uma leitura gera

```python
# 8.a.1
pedidos.rdd.getNumPartitions()

```

```
6
```

Seis partições para 16 arquivos de cerca de 30 MB. O Spark calcula um tamanho-alvo de partição — o menor entre `spark.sql.files.maxPartitionBytes` (128 MB) e o total de bytes dividido pelo número de núcleos — e empacota os arquivos em partições até esse tamanho, somando a cada arquivo um custo de abertura (`spark.sql.files.openCostInBytes`, 4 MB). Diminua o tamanho-alvo:

```python
# 8.a.2
spark.conf.set("spark.sql.files.maxPartitionBytes", "32m")
print(spark.read.parquet("dados/infobarshop/pedidos").rdd.getNumPartitions())
spark.conf.unset("spark.sql.files.maxPartitionBytes")

```

```
16
```

Partições menores dão mais paralelismo, até o ponto em que o custo fixo de cada task passa a dominar. A referência usual é de **100 a 200 MB por partição** de leitura.

### 8.b. O problema dos arquivos pequenos

![Quatro quadros. 500 arquivos pequenos de cerca de 1 MB, cada um com custo fixo de abertura, contra 4 arquivos de cerca de 120 MB depois de um coalesce(4). Um partitionBy por UF em que cada task grava um arquivo em cada pasta de UF, contra um repartition por UF antes do partitionBy, que grava um arquivo por pasta, com o arquivo de SP muito maior que os outros](diagramas/08a-arquivos.svg)

Um job que grava com 500 partições grava 500 arquivos:

```python
# 8.b.1
%time pedidos.repartition(500).write.mode("overwrite").parquet("saida/pedidos_fragmentado")

```

```
CPU times: user 4.78 ms, sys: 1.09 ms, total: 5.87 ms
Wall time: 29.6 s
```

No segundo terminal:

```sh
# 8.b.2
ls saida/pedidos_fragmentado/*.parquet | wc -l
du -sh dados/infobarshop/pedidos saida/pedidos_fragmentado

```

```
500
481M	dados/infobarshop/pedidos
518M	saida/pedidos_fragmentado
```

Os mesmos dados, em arquivos de cerca de 1 MB, ocupam mais espaço: cada arquivo tem o seu cabeçalho, e a compressão rende menos em pedaços pequenos. E a leitura fica mais cara:

```python
# 8.b.3
fragmentado = spark.read.parquet("saida/pedidos_fragmentado")
print(fragmentado.rdd.getNumPartitions())
medir("8.b: 500 arquivos", fragmentado.groupBy("produto").count())
medir("8.b: 16 arquivos", pedidos.groupBy("produto").count())

```

```
20
8.b: 500 arquivos: 1.2 s
  stage 187:   20 tasks | mediana    93 ms | máximo   184 ms
  stage 189:    1 tasks | mediana     2 ms | máximo     2 ms
8.b: 16 arquivos: 0.5 s
  stage 190:    6 tasks | mediana   130 ms | máximo   154 ms
  stage 192:    1 tasks | mediana     1 ms | máximo     1 ms
```

Os 500 arquivos viraram 20 partições: o Spark empacota vários arquivos pequenos em cada uma, somando o custo de abertura de cada arquivo (8.a). Mesmo assim, a leitura ficou mais lenta. Cada arquivo é aberto, tem o rodapé lido e é planejado, e no S3 cada um é uma requisição HTTP. Com milhares de arquivos, esse custo fixo domina. É o problema mais comum dos data lakes alimentados por jobs frequentes, cada um gravando alguns arquivos pequenos.

### 8.c. Compactando

A solução é reescrever os dados em menos arquivos. `coalesce` junta partições sem shuffle (seção 6.e do intro):

```python
# 8.c.1
%time fragmentado.coalesce(4).write.mode("overwrite").parquet("saida/pedidos_compactado")

```

```
CPU times: user 828 μs, sys: 1.92 ms, total: 2.74 ms
Wall time: 10.1 s
```

```sh
# 8.c.2
ls saida/pedidos_compactado/*.parquet | wc -l
du -sh saida/pedidos_compactado

```

```
4
478M	saida/pedidos_compactado
```

Quatro arquivos de cerca de 120 MB, e o tamanho volta ao original. Os formatos de tabela, como o Apache Iceberg, fazem essa compactação como uma operação de manutenção — é um dos assuntos do próximo laboratório.

### 8.d. Quantos arquivos um `partitionBy` grava

No intro, `partitionBy` criou uma pasta por valor de coluna. Quantos arquivos vão em cada pasta? Grave os pedidos por UF:

```python
# 8.d.1
%time pedidos.write.mode("overwrite").partitionBy("uf").parquet("saida/pedidos_por_uf")

```

```
CPU times: user 2.01 ms, sys: 1.11 ms, total: 3.12 ms
Wall time: 13.5 s
```

```sh
# 8.d.2
ls -d saida/pedidos_por_uf/uf=* | wc -l
find saida/pedidos_por_uf -name "*.parquet" | wc -l

```

```
20
120
```

Vinte pastas, uma por UF, e 120 arquivos. Cada uma das 6 tasks tinha pedidos de todas as 20 UFs, e cada task grava um arquivo em cada pasta que encontra: 6 × 20 = 120 arquivos. Com 200 tasks e 27 UFs, seriam 5.400. Para um arquivo por pasta, redistribua pela coluna antes de gravar:

```python
# 8.d.3
%time pedidos.repartition("uf").write.mode("overwrite").partitionBy("uf").parquet("saida/pedidos_por_uf")

```

```
CPU times: user 2.84 ms, sys: 0 ns, total: 2.84 ms
Wall time: 13.1 s
```

```sh
# 8.d.4
find saida/pedidos_por_uf -name "*.parquet" | wc -l
du -sh saida/pedidos_por_uf/uf=SP saida/pedidos_por_uf/uf=AL

```

```
20
131M	saida/pedidos_por_uf/uf=SP
13M	saida/pedidos_por_uf/uf=AL
```

Vinte arquivos, um por UF. Mas repare nos tamanhos: São Paulo, com os pedidos do Atacadão, é dez vezes maior que Alagoas, e foi gravada por **uma** task. `repartition` pela coluna herda o skew dela. Num volume real, a saída é limitar o tamanho de cada arquivo com a opção `maxRecordsPerFile` na gravação.

### 8.e. O que você deve conseguir explicar

1. Como o Spark decide quantas partições uma leitura de Parquet gera, e como mudar isso.
2. Por que muitos arquivos pequenos deixam a leitura lenta, e como compactá-los.
3. Quantos arquivos um `partitionBy` grava, e como controlar esse número.
4. Por que `repartition` por uma coluna com skew grava arquivos desiguais.

---

## 9. UDFs

> Esta seção usa `pedidos` e `F` (2.c.1), e `medir` (3.d.1).

### 9.a. Uma UDF Python

O programa de fidelidade da infobarshop dá 1 ponto a cada R$ 10 de um pedido, e pontos em dobro nos pedidos de R$ 2.000 ou mais. Em Python puro, a regra é uma função de quatro linhas, e `F.udf` a transforma numa função do Spark. Quantos pontos os 10 milhões de pedidos renderam?

```python
# 9.a.1
def pontos(valor):
    if valor >= 2000:
        return int(valor // 10) * 2
    return int(valor // 10)

pontos_udf = F.udf(pontos, "long")
valor = F.col("valor_unitario") * F.col("quantidade")
com_udf = pedidos.select(F.sum(pontos_udf(valor)).alias("pontos"))
medir("9.a: UDF Python", com_udf)

```

```
9.a: UDF Python: 13.8 s
  stage 198:    6 tasks | mediana  4992 ms | máximo  6514 ms
  stage 200:    1 tasks | mediana     5 ms | máximo     5 ms
```

### 9.b. Uma pandas UDF

A mesma regra, escrita sobre uma **série** do pandas em vez de um valor de cada vez:

```python
# 9.b.1
import pandas as pd

@F.pandas_udf("long")
def pontos_pandas(valor: pd.Series) -> pd.Series:
    base = (valor // 10).astype("int64")
    return base.where(valor < 2000, base * 2)

com_pandas = pedidos.select(F.sum(pontos_pandas(valor)).alias("pontos"))
medir("9.b: pandas UDF", com_pandas)

```

```
9.b: pandas UDF: 3.7 s
  stage 201:    6 tasks | mediana  1223 ms | máximo  1477 ms
  stage 203:    1 tasks | mediana     0 ms | máximo     0 ms
```

`base.where(condição, outro)` mantém o valor de `base` onde a condição é verdadeira e usa `outro` onde é falsa: é o `if` da função anterior, aplicado à série inteira de uma vez.

### 9.c. A função nativa

E a mesma regra com as funções do próprio Spark:

```python
# 9.c.1
base = F.floor(valor / 10)
nativa = pedidos.select(F.sum(F.when(valor >= 2000, base * 2).otherwise(base)).alias("pontos"))
medir("9.c: função nativa", nativa)

```

```
9.c: função nativa: 0.5 s
  stage 204:    6 tasks | mediana    84 ms | máximo   267 ms
  stage 206:    1 tasks | mediana     0 ms | máximo     0 ms
```

As três dão o mesmo resultado:

```python
# 9.c.2
com_udf.union(com_pandas).union(nativa).show()

```

```
+----------+
|    pontos|
+----------+
|2280612880|
|2280612880|
|2280612880|
+----------+
```

### 9.d. Por que a diferença

![O caminho dos dados em três casos. Na UDF Python, o executor na JVM envia lotes Arrow ao processo Python, que cria um objeto por valor e chama a função uma vez por linha. Na pandas UDF, os lotes Arrow chegam como séries do pandas e a função é chamada uma vez por lote, vetorizada. Na função nativa, nada sai da JVM, e o processo Python não é usado](diagramas/09a-udfs.svg)

O Spark roda na JVM; o seu código Python, num processo Python separado, ao lado de cada executor. Uma UDF obriga os dados a atravessar essa fronteira, ida e volta. No Spark 4.3, os dois tipos de UDF atravessam em lotes no formato **Apache Arrow**; a diferença está no que acontece do lado do Python:

| | UDF Python | pandas UDF | Função nativa |
|---|---|---|---|
| Onde roda | processo Python | processo Python | JVM |
| Como os dados chegam ao Python | em lotes Arrow, convertidos em um objeto Python por valor | em lotes Arrow, entregues como séries do pandas | não vão ao Python |
| Como o código roda | uma chamada de função Python por linha | uma chamada por lote, com operações vetorizadas (o laço roda em código compilado do NumPy) | código gerado e compilado pelo Spark (*whole-stage codegen*) |
| O Catalyst enxerga dentro? | não: é uma caixa-preta | não | sim: pode reordenar, simplificar, empurrar filtros |

Confira no plano da UDF Python:

```python
# 9.d.1
com_udf.explain()

```

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[], functions=[sum(pythonUDF0#1362L)])
   +- Exchange SinglePartition, ENSURE_REQUIREMENTS, [plan_id=4726]
      +- HashAggregate(keys=[], functions=[partial_sum(pythonUDF0#1362L)])
         +- Project [pythonUDF0#1362L]
            +- ArrowEvalPython [pontos((valor_unitario#2 * cast(quantidade#3 as double)))#1272L], [pythonUDF0#1362L], 101
               +- FileScan parquet [valor_unitario#2,quantidade#3] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pedidos], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<valor_unitario:double,quantidade:int>
```

O `ArrowEvalPython` é a fronteira: abaixo dele, o `Scan` entrega as colunas; acima, o resultado já voltou para a JVM. A pandas UDF aparece com o mesmo operador. Em versões anteriores do Spark, ou com `spark.sql.execution.pythonUDF.arrow.enabled=false`, a UDF Python aparece como `BatchEvalPython`, e as linhas atravessam serializadas com *pickle*, mais devagar ainda.

A regra prática: **primeiro, procure uma função nativa** — a lista em `pyspark.sql.functions` é longa, e `F.when`, `F.regexp_extract`, `F.transform` e companhia cobrem a maior parte dos casos. Se a lógica realmente exige Python (uma biblioteca, um modelo), use uma **pandas UDF**. A UDF linha a linha fica para quando não houver alternativa.

### 9.e. O que você deve conseguir explicar

1. Por que uma UDF Python é lenta, mesmo com uma lógica trivial.
2. O que muda numa pandas UDF, se os dados atravessam em lotes Arrow nos dois casos.
3. Por que o Catalyst não consegue otimizar o que acontece dentro de uma UDF.
4. Como reconhecer uma UDF no plano físico, e o que `ArrowEvalPython` e `BatchEvalPython` indicam.

---

## 10. Window functions

> Esta seção usa `pedidos`, `F` e `Window` (2.c.1), e `medir` (3.d.1).

### 10.a. Ranking dentro de grupos

Uma *window function* calcula um valor para cada linha olhando para um conjunto de linhas relacionadas — a janela —, sem juntá-las numa só, como faria um `groupBy`. A janela é definida por três partes:

![A definição de uma janela com partitionBy, orderBy e rowsBetween. À esquerda, row_number numera os produtos de SP e de AL por faturamento, e o filtro posição menor ou igual a 3 descarta o quarto de SP. À direita, a moldura do acumulado vai do primeiro mês até o mês atual, abril](diagramas/10a-window.svg)

Os três produtos de maior faturamento em cada UF:

```python
# 10.a.1
por_uf_produto = (pedidos.groupBy("uf", "produto")
                  .agg(F.sum(F.col("valor_unitario") * F.col("quantidade")).alias("faturamento")))
ranking = Window.partitionBy("uf").orderBy(F.desc("faturamento"))
top3 = (por_uf_produto
        .withColumn("posicao", F.row_number().over(ranking))
        .filter(F.col("posicao") <= 3))
top3.filter(F.col("uf").isin("SP", "AL")).orderBy("uf", "posicao").show()

```

```
+---+---------+-----------+-------+
| uf|  produto|faturamento|posicao|
+---+---------+-----------+-------+
| AL|       TV|  8.38075E7|      1|
| AL|GELADEIRA|   6.6506E7|      2|
| AL| NOTEBOOK|   5.0631E7|      3|
| SP|       TV| 9.008375E8|      1|
| SP|GELADEIRA|  7.18238E8|      2|
| SP| NOTEBOOK|  5.37342E8|      3|
+---+---------+-----------+-------+
```

| Função | O que devolve |
|---|---|
| `row_number()` | 1, 2, 3... sem empates |
| `rank()` | empates recebem a mesma posição, e a seguinte pula (1, 1, 3) |
| `dense_rank()` | empates recebem a mesma posição, sem pular (1, 1, 2) |

### 10.b. Acumulado e variação

O faturamento mensal do Atacadão, o acumulado no período e a variação em relação ao mês anterior:

```python
# 10.b.1
mensal = (pedidos.filter(F.col("id_cliente") == 15001)
          .groupBy(F.date_trunc("month", "data_criacao").alias("mes"))
          .agg(F.sum(F.col("valor_unitario") * F.col("quantidade")).alias("faturamento")))
no_tempo = Window.orderBy("mes")
ate_aqui = no_tempo.rowsBetween(Window.unboundedPreceding, Window.currentRow)
(mensal
 .withColumn("acumulado", F.sum("faturamento").over(ate_aqui))
 .withColumn("variacao", F.round(F.col("faturamento") / F.lag("faturamento").over(no_tempo) - 1, 3))
 .orderBy("mes")
 .show(13))

```

```
26/12/06 19:13:58 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
26/12/06 19:13:58 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
26/12/06 19:13:58 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
26/12/06 19:13:59 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
26/12/06 19:13:59 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
26/12/06 19:13:59 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
26/12/06 19:13:59 WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
+-------------------+-----------+------------+--------+
|                mes|faturamento|   acumulado|variacao|
+-------------------+-----------+------------+--------+
|2024-01-01 00:00:00| 6.655331E7|  6.655331E7|    NULL|
|2024-02-01 00:00:00| 7.590473E7| 1.4245804E8|   0.141|
|2024-03-01 00:00:00| 9.466607E7| 2.3712411E8|   0.247|
|2024-04-01 00:00:00|  9.44221E7| 3.3154621E8|  -0.003|
|2024-05-01 00:00:00|1.1289746E8| 4.4444367E8|   0.196|
|2024-06-01 00:00:00| 9.538085E7| 5.3982452E8|  -0.155|
|2024-07-01 00:00:00| 9.495661E7| 6.3478113E8|  -0.004|
|2024-08-01 00:00:00|1.0354561E8| 7.3832674E8|    0.09|
|2024-09-01 00:00:00| 9.472301E7| 8.3304975E8|  -0.085|
|2024-10-01 00:00:00|1.0414815E8|  9.371979E8|     0.1|
|2024-11-01 00:00:00|1.7030533E8|1.10750323E9|   0.635|
|2024-12-01 00:00:00|1.4112965E8|1.24863288E9|  -0.171|
|2025-01-01 00:00:00| 7.991121E7|1.32854409E9|  -0.434|
+-------------------+-----------+------------+--------+
only showing top 13 rows
```

O `WARN` no meio da saída é importante: uma janela **sem** `partitionBy` coloca todas as linhas numa partição só, numa task só. Aqui não há problema, porque `mensal` tem 25 linhas. Com 10 milhões, seria o skew mais extremo possível: um núcleo trabalhando e os demais parados. `lag` olha para a linha anterior da janela, e a variação de outubro para novembro mostra a Black Friday.

### 10.c. O custo de uma janela

A data do primeiro pedido de cada cliente, com uma window function sobre os 10 milhões de pedidos:

```python
# 10.c.1
primeiro = Window.partitionBy("id_cliente").orderBy("data_criacao")
com_janela = (pedidos.withColumn("n", F.row_number().over(primeiro))
              .filter(F.col("n") == 1)
              .select("id_cliente", F.col("data_criacao").alias("primeiro_pedido")))
medir("10.c: window", com_janela)

```

```
10.c: window: 6.1 s
  stage 223:    6 tasks | mediana  1991 ms | máximo  2133 ms
  stage 225:    1 tasks | mediana    83 ms | máximo    83 ms
```

Veja o plano:

```python
# 10.c.2
com_janela.explain()

```

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Project [id_cliente#6, data_criacao#4 AS primeiro_pedido#1432]
   +- Filter (n#1430 = 1)
      +- Window [row_number() windowspecdefinition(id_cliente#6, data_criacao#4 ASC NULLS FIRST, specifiedwindowframe(RowFrame, unboundedpreceding$(), currentrow$())) AS n#1430], [id_cliente#6], [data_criacao#4 ASC NULLS FIRST]
         +- WindowGroupLimit [id_cliente#6], [data_criacao#4 ASC NULLS FIRST], row_number(), 1, Final
            +- Sort [id_cliente#6 ASC NULLS FIRST, data_criacao#4 ASC NULLS FIRST], false, 0
               +- Exchange hashpartitioning(id_cliente#6, 200), ENSURE_REQUIREMENTS, [plan_id=5166]
                  +- WindowGroupLimit [id_cliente#6], [data_criacao#4 ASC NULLS FIRST], row_number(), 1, Partial
                     +- Sort [id_cliente#6 ASC NULLS FIRST, data_criacao#4 ASC NULLS FIRST], false, 0
                        +- FileScan parquet [data_criacao#4,id_cliente#6] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/home/barbosa/project/dados/infobarshop/pedidos], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<data_criacao:timestamp,id_cliente:int>
```

Leia de baixo para cima. Desde o Spark 3.5, o otimizador reconhece o padrão `row_number()` seguido de um filtro `== 1` e acrescenta um `WindowGroupLimit` antes do shuffle (`Partial`): cada task de leitura guarda só o primeiro pedido de cada cliente que encontrou, como uma agregação parcial. Por isso o Atacadão não pesa no shuffle. Mas, para achar esse primeiro pedido, cada task **ordena** todas as suas linhas por cliente e data (o `Sort` logo acima do `FileScan`): são 10 milhões de linhas ordenadas. Quando só interessa um valor por grupo, uma agregação responde a mesma pergunta sem ordenar nada:

```python
# 10.c.3
com_agregacao = pedidos.groupBy("id_cliente").agg(F.min("data_criacao").alias("primeiro_pedido"))
medir("10.c: groupBy", com_agregacao)
print(com_janela.exceptAll(com_agregacao).count())

```

```
10.c: groupBy: 0.9 s
  stage 226:    6 tasks | mediana   254 ms | máximo   358 ms
  stage 228:    1 tasks | mediana    39 ms | máximo    39 ms
0
```

O mesmo resultado — o `exceptAll` não encontrou nenhuma linha diferente —, em uma fração do tempo. Use window functions quando precisar de **cada linha** com um valor calculado sobre o grupo (ranking, acumulado, `lag`); quando precisar de **um valor por grupo**, agregue. E, se a janela for inevitável, aplique-a depois de agregar, como em 10.a e 10.b, sobre milhares de linhas, não sobre milhões.

### 10.d. O que você deve conseguir explicar

1. As três partes da definição de uma janela: partição, ordem e moldura.
2. A diferença entre `row_number`, `rank` e `dense_rank`.
3. O risco de uma janela sem `partitionBy`.
4. Por que uma janela sobre dados brutos custa mais que uma agregação, mesmo com o `WindowGroupLimit`, e quando trocar uma pela outra.

**→ Parte 4.** Feche o `pyspark`. A partir daqui, o código sai do shell.

```python
# 10.d.1
exit()

```

---

# Parte 4 — Fora do shell

## 11. Experimentos com `spark-submit`

### 11.a. Um programa, várias configurações

No shell, cada `spark.conf.set` mudava a sessão inteira, e era fácil esquecer o que estava ligado. Para comparar configurações de verdade, rode o **mesmo programa** várias vezes, mudando só a configuração, pela linha de comando. O programa abaixo monta um relatório de faturamento aprovado por UF e cliente — dois joins e uma agregação —, grava o resultado e imprime o tempo e as configurações em vigor:

```sh
# 11.a.1
mkdir -p jobs
cat > jobs/experimento.py <<'EOF'
"""Relatório de faturamento por UF e cliente, para comparar configurações."""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
nome = spark.sparkContext.appName
inicio = time.time()

pedidos = spark.read.parquet("dados/infobarshop/pedidos")
pagamentos = spark.read.parquet("dados/infobarshop/pagamentos")
clientes = spark.read.parquet("dados/infobarshop/clientes")

relatorio = (pedidos.join(pagamentos, "id_pedido")
             .filter(F.col("status"))
             .join(clientes, pedidos.id_cliente == clientes.id)
             .groupBy("uf", "nome")
             .agg(F.round(F.sum("valor_pagamento"), 2).alias("faturamento")))
relatorio.write.mode("overwrite").parquet(f"saida/experimento/{nome}")

conf = spark.conf.get
print(f"{nome:24} {time.time() - inicio:5.1f} s | "
      f"AQE={conf('spark.sql.adaptive.enabled')} | "
      f"broadcast={conf('spark.sql.autoBroadcastJoinThreshold')}")
spark.stop()
EOF

```

### 11.b. Três execuções

```sh
# 11.b.1
spark-submit --name padrao jobs/experimento.py 2>/dev/null
spark-submit --name sem-aqe --conf spark.sql.adaptive.enabled=false jobs/experimento.py 2>/dev/null
spark-submit --name sem-aqe-sem-broadcast --conf spark.sql.adaptive.enabled=false \
  --conf spark.sql.autoBroadcastJoinThreshold=-1 jobs/experimento.py 2>/dev/null

```

```
padrao                    25.6 s | AQE=true | broadcast=10485760b
sem-aqe                   35.3 s | AQE=false | broadcast=10485760b
sem-aqe-sem-broadcast     41.7 s | AQE=false | broadcast=-1
```

O `2>/dev/null` esconde os avisos do Spark, que saem na saída de erro, e deixa só a linha do relatório. `--name` dá a cada execução um nome, que aparece no History Server. `--conf` muda uma configuração só para aquela execução: é o equivalente, na linha de comando, ao `spark.conf.set` do shell.

### 11.c. Comparando no History Server

Abra o History Server, `http://<IP-PUBLICO>:8080/proxy/18080/`:

![A lista de aplicações do History Server, com o nome, o início, o fim e a duração de cada uma: os shells pyspark, os dois relatórios do desafio e as três execuções do experimento — padrao com 28 s, sem-aqe com 38 s e sem-aqe-sem-broadcast com 44 s](images/11c-history-server.png)

As três execuções estão lá, com a duração de cada uma (que inclui a subida e o encerramento da aplicação, por isso é um pouco maior que o tempo impresso pelo programa). Clique numa delas e abra a aba **SQL / DataFrame**: a consulta de gravação mostra o plano que de fato rodou. Compare os joins com os clientes: `BroadcastHashJoin` nas duas primeiras, `SortMergeJoin` na terceira. A diferença de tempo entre as execuções tem endereço no plano.

> **Atenção!** Num cluster gerenciado, como o Amazon EMR ou o AWS Glue, é assim que se faz tuning: o código não muda; a configuração vai no `spark-submit`, nos parâmetros do job ou no `spark-defaults.conf`, e o History Server guarda o histórico para comparar.

### 11.d. O que você deve conseguir explicar

1. Por que comparar configurações com `spark-submit` é mais confiável que no shell.
2. Como passar uma configuração para uma única execução.
3. Como usar o History Server para comparar o plano e a duração de duas execuções.

---

## 12. Desafio

### 12.a. O relatório lento

A equipe de dados da infobarshop escreveu o relatório de clientes abaixo. Ele funciona, e o resultado está certo, mas leva tempo demais. Crie o script e execute-o:

```sh
# 12.a.1
cat > jobs/relatorio_lento.py <<'EOF'
"""Relatório de clientes da infobarshop: a versão lenta."""
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (SparkSession.builder.appName("relatorio-lento")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")
         .getOrCreate())
inicio = time.time()

pedidos = spark.read.parquet("dados/infobarshop/pedidos").cache()
pagamentos = spark.read.parquet("dados/infobarshop/pagamentos")
clientes = spark.read.parquet("dados/infobarshop/clientes")


def faixa(valor):
    if valor < 500:
        return "baixo"
    if valor < 2000:
        return "médio"
    return "alto"


faixa_udf = F.udf(faixa, "string")

# data do último pedido de cada cliente
ultimo = Window.partitionBy("id_cliente").orderBy(F.desc("data_criacao"))
ultimos = (pedidos.withColumn("n", F.row_number().over(ultimo))
           .filter(F.col("n") == 1)
           .select("id_cliente", F.col("data_criacao").alias("ultimo_pedido")))

# pedidos aprovados, com a faixa de valor de cada pagamento
aprovados = (pedidos.join(pagamentos, "id_pedido")
             .filter(F.col("status"))
             .withColumn("faixa", faixa_udf(F.col("valor_pagamento"))))
por_cliente = aprovados.groupBy("id_cliente").agg(
    F.count("*").alias("pedidos"),
    F.round(F.sum("valor_pagamento"), 2).alias("faturamento"),
    F.sum(F.when(F.col("faixa") == "alto", 1).otherwise(0)).alias("pedidos_alto_valor"))

relatorio = (por_cliente.join(ultimos, "id_cliente")
             .join(clientes, por_cliente.id_cliente == clientes.id)
             .select("id_cliente", "nome", "pedidos", "faturamento", "pedidos_alto_valor", "ultimo_pedido"))
relatorio.repartition(200).write.mode("overwrite").parquet("saida/desafio/relatorio_lento")

print(f"relatorio-lento: {time.time() - inicio:.1f} s")
spark.stop()
EOF
spark-submit jobs/relatorio_lento.py 2>/dev/null

```

```
relatorio-lento: 67.4 s
```

Se aparecer também uma linha com `[warning][gc,alloc]`, siga em frente: é a JVM avisando que a memória ficou apertada. O resultado sai certo, e o aviso já é uma pista para o diagnóstico.

### 12.b. A tarefa

Escreva `jobs/relatorio_rapido.py`, que grave em `saida/desafio/relatorio_rapido` **o mesmo resultado** em, no máximo, **metade do tempo**. Antes de mudar código, faça o diagnóstico: abra a execução `relatorio-lento` no History Server e procure, nos planos e nos stages, cada uma das fontes de custo da seção 1.b. Há pelo menos seis decisões ruins no script — todas assunto deste laboratório.

Dicas, se precisar:

1. Leia as duas configurações no início do script. O que elas desligam?
2. Para que serve o `cache()` dos pedidos? Quantas vezes eles são lidos?
3. A janela devolve uma linha por cliente. Há um jeito mais barato de chegar à mesma data?
4. A faixa de valor precisa de Python?
5. Quantos arquivos o relatório grava, e de que tamanho?

<details>
<summary><strong>Solução</strong> (tente antes de abrir)</summary>

| Decisão do script lento | Custo | Mudança |
|---|---|---|
| AQE desligado | 200 partições em todo shuffle, sem replanejamento | remover a configuração |
| broadcast desligado | sort-merge com os clientes, com o skew do Atacadão | remover a configuração |
| `cache()` dos pedidos | materializa as 7 colunas de 10 milhões de linhas, que são lidas duas vezes, mas o Parquet lê só as colunas necessárias | remover o `cache()` |
| janela para o último pedido | ordenação dos 10 milhões de pedidos por cliente e data | `max("data_criacao")` num `groupBy` |
| UDF Python por pagamento | 8,6 milhões de chamadas Python | `F.when` nativo, direto na agregação |
| `repartition(200)` na gravação | um shuffle a mais e 200 arquivos minúsculos | `coalesce(1)`: são 15 mil linhas |

```sh
# 12.b.1
cat > jobs/relatorio_rapido.py <<'EOF'
"""Relatório de clientes da infobarshop: a versão rápida."""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("relatorio-rapido").getOrCreate()
inicio = time.time()

pedidos = spark.read.parquet("dados/infobarshop/pedidos")
pagamentos = spark.read.parquet("dados/infobarshop/pagamentos")
clientes = spark.read.parquet("dados/infobarshop/clientes")

ultimos = pedidos.groupBy("id_cliente").agg(F.max("data_criacao").alias("ultimo_pedido"))

por_cliente = (pedidos.join(pagamentos, "id_pedido")
               .filter(F.col("status"))
               .groupBy("id_cliente").agg(
                   F.count("*").alias("pedidos"),
                   F.round(F.sum("valor_pagamento"), 2).alias("faturamento"),
                   F.sum(F.when(F.col("valor_pagamento") >= 2000, 1).otherwise(0)).alias("pedidos_alto_valor")))

relatorio = (por_cliente.join(ultimos, "id_cliente")
             .join(clientes, por_cliente.id_cliente == clientes.id)
             .select("id_cliente", "nome", "pedidos", "faturamento", "pedidos_alto_valor", "ultimo_pedido"))
relatorio.coalesce(1).write.mode("overwrite").parquet("saida/desafio/relatorio_rapido")

print(f"relatorio-rapido: {time.time() - inicio:.1f} s")
spark.stop()
EOF
spark-submit jobs/relatorio_rapido.py 2>/dev/null

```

```
relatorio-rapido: 24.0 s
```

</details>

### 12.c. Conferindo

O resultado precisa ser **o mesmo**, linha a linha. Abra o `pyspark` e compare as duas saídas:

```sh
# 12.c.1
pyspark

```

```
WARNING: Using incubator modules: jdk.incubator.vector
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /__ / .__/\_,_/_/ /_/\_\   version 4.3.0
      /_/

Using Python version 3.12.3 (main, Dec 15 2026 18:28:39)
Spark context Web UI available at http://localhost:4040
Spark context available as 'sc' (master = local[*], app id = local-1796595485385).
SparkSession available as 'spark'.
```

```python
# 12.c.2
from pyspark.sql import functions as F

lento = spark.read.parquet("saida/desafio/relatorio_lento")
rapido = spark.read.parquet("saida/desafio/relatorio_rapido")
print(lento.count(), rapido.count())
print(lento.exceptAll(rapido).count(), rapido.exceptAll(lento).count())

```

```
15001 15001
0 0
```

Duas contagens de 15.001 e duas diferenças zero: os relatórios são idênticos. Os maiores clientes:

```python
# 12.c.3
rapido.orderBy(F.desc("faturamento")).show(3, truncate=False)

```

```
+----------+--------------------+-------+--------------+------------------+-------------------+
|id_cliente|nome                |pedidos|faturamento   |pedidos_alto_valor|ultimo_pedido      |
+----------+--------------------+-------+--------------+------------------+-------------------+
|15001     |Atacadão Barbosa    |1722193|2.4064858215E9|421860            |2026-01-31 23:58:47|
|4275      |Vitor Gabriel Cirino|538    |816634.5      |139               |2026-01-31 22:33:59|
|7684      |Danilo Azevedo      |517    |814111.5      |147               |2026-01-31 13:00:28|
+----------+--------------------+-------+--------------+------------------+-------------------+
only showing top 3 rows
```

```python
# 12.c.4
exit()

```

Por fim, a verificação do ambiente deve mostrar tudo o que você criou:

```sh
# 12.c.5
curl -sS https://raw.githubusercontent.com/labzinho/spark-advanced-performance-demo/main/scripts/check.sh | bash

```

```
Ferramentas
  ✓ Apache Spark 4.3.0
  ✓ Java 21.0.13.1
  ✓ Python 3.12.3
  ✓ IPython 9.19.1 (o interpretador do shell pyspark)
  ✓ pandas 2.3.3 e pyarrow 26.0.1 (as pandas UDFs da seção 9)

Dados da infobarshop
  ✓ preparação do primeiro boot concluída
  ✓ dados/infobarshop/pedidos (481M)
  ✓ dados/infobarshop/pagamentos (478M)
  ✓ dados/infobarshop/clientes (952K)

Spark
  ✓ job de teste: 10.000.000 pedidos, 10.000.000 pagamentos e 15.001 clientes
  ✓ History Server respondendo (porta 18080)
  ! nenhuma aplicação Spark aberta (a Spark UI só existe com o pyspark ou um spark-submit rodando)

O que você já criou
  ✓ saida/pedidos_fragmentado (518M)
  ✓ saida/pedidos_compactado (478M)
  ✓ saida/pedidos_por_uf (474M)
  ✓ jobs/experimento.py (4.0K)
  ✓ saida/experimento (12M)
  ✓ jobs/relatorio_lento.py (4.0K)
  ✓ saida/desafio/relatorio_lento (2.4M)
  ✓ saida/desafio/relatorio_rapido (444K)

Resultado
  Ambiente pronto.
```

**→ Próximo passo.** O laboratório seguinte, ainda em preparação, troca os arquivos Parquet soltos por tabelas **Apache Iceberg** — com transações, histórico e compactação — e acrescenta **Structured Streaming** e **Spark Connect**.

---

## Referências

### Documentação

| Fonte | Seções |
|---|---|
| [Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html): AQE, hints, partições e cache | 4 a 8 |
| [Monitoring and Instrumentation](https://spark.apache.org/docs/latest/monitoring.html): Spark UI, API REST e History Server | 3, 11 |
| [Web UI](https://spark.apache.org/docs/latest/web-ui.html): as abas Jobs, Stages, Storage e SQL | 3 |
| [Join Hints](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html) | 5 |
| [Arrow in PySpark e pandas UDFs](https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html) | 9 |
| [Window Functions](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-window.html) | 10 |
| [Spark Configuration](https://spark.apache.org/docs/latest/configuration.html) | Apêndice D |

### Artigos e livros

| Fonte | Seções |
|---|---|
| M. Armbrust et al. [*Spark SQL: Relational Data Processing in Spark*](https://dl.acm.org/doi/10.1145/2723372.2742797). SIGMOD 2015. | 3, 9 |
| [*Adaptive Query Execution: Speeding Up Spark SQL at Runtime*](https://www.databricks.com/blog/2020/05/29/adaptive-query-execution-speeding-up-spark-sql-at-runtime.html). Databricks, 2020. | 4, 6 |
| J. Damji, B. Wenig, T. Das e D. Lee. *Learning Spark*, 2ª ed. O'Reilly, 2020. Cap. 7, "Optimizing and Tuning Spark Applications". | 4 a 8 |

### Para ir além

| Fonte | Seções |
|---|---|
| [spark-intro-demo](https://github.com/labzinho/spark-intro-demo): o primeiro contato com o Spark. | Pré-requisitos |
| [pyspark-poo](https://github.com/labzinho/pyspark-poo): estruturando um projeto PySpark. | 11 |

---

## A. Encerrando o ambiente

Ao fim de cada sessão de estudo, pare a instância: no Console AWS (`us-east-1`), **EC2** > **Instances**, selecione a sua instância **`lab-spark-advanced-<data e hora>`** e clique em **Instance state** > **Stop instance**. Os arquivos são preservados, e na próxima vez basta seguir [Retomando o laboratório](#retomando-o-laboratório).

Quando o laboratório tiver terminado de vez, use **Instance state** > **Terminate instance**. Isso apaga a instância e o disco, e a cobrança termina. O Security Group `lab-spark-sg` não tem custo e pode ficar.

## B. Troubleshooting

Antes de qualquer coisa, rode a verificação — ela costuma responder sozinha:

<!-- executor: pular -->
```sh
curl -sS https://raw.githubusercontent.com/labzinho/spark-advanced-performance-demo/main/scripts/check.sh | bash

```

### O `launch-lab.sh` termina com erro

O script mostra a resposta da AWS. As causas mais comuns:

| Mensagem | O que fazer |
|---|---|
| `Nenhuma VPC padrão encontrada` | crie uma com `aws ec2 create-default-vpc`, no próprio CloudShell, e execute o script de novo |
| `VcpuLimitExceeded` | a conta atingiu o limite de vCPUs ligadas: pare outra instância, ou peça um aumento em **Service Quotas** > **Amazon EC2** > **Running On-Demand Standard instances** |
| `PendingVerification` | a AWS ainda está validando a sua conta, o que é comum nas recém-criadas: aguarde o e-mail de confirmação e tente de novo |
| `UnauthorizedOperation` | o seu usuário não tem permissão para criar instâncias EC2: use um com a política `AmazonEC2FullAccess` |

### A página `http://<IP-PUBLICO>:8080` não abre

- Logo após o `launch-lab.sh`, a instância pode ainda estar instalando o Docker e baixando a imagem: aguarde de 3 a 5 minutos e atualize o navegador.
- Confira se o endereço começa com `http://`: alguns navegadores trocam para `https://` sozinhos, e a IDE não responde nele.
- Depois de religar a instância, use o **novo** IP público — ele muda a cada reinício.
- Redes de empresas costumam bloquear a porta 8080. Teste em outra rede, como a do celular.

### Os dados de `dados/infobarshop` não existem

A geração roda em segundo plano no primeiro boot e leva de um a dois minutos. Confira o log e, se ele terminar com `FALHOU`, rode a preparação de novo — ela só gera o que estiver faltando:

<!-- executor: pular -->
```sh
cat /var/log/lab/carga.log
preparar-dados

```

### `medir` dá `HTTPError` ou não mostra nenhum stage

A função lê a Spark UI do `pyspark` em `localhost:4040`. Se houver **dois** `pyspark` abertos, o segundo usa a porta 4041, e a função lê a aplicação errada. Feche os shells extras com `exit()` e abra um só. Se nenhum stage aparecer, a descrição foi usada antes: cada medida precisa de uma descrição nova.

### A Spark UI não abre, ou abre uma página em branco

- Use o endereço completo, com `/jobs/` no fim: `http://<IP-PUBLICO>:8080/proxy/4040/jobs/`.
- A Spark UI só existe enquanto houver um `pyspark` ou um `spark-submit` em execução. Para ver uma aplicação que já terminou, use o History Server (`/proxy/18080/`).

### `WARN MemoryStore: Not enough space to cache`

O cache não coube na memória e foi para o disco (nível `MEMORY_AND_DISK`). Confira se o `pyspark` foi aberto com `--driver-memory 3g` (bloco 2.a.2) e se os caches anteriores foram liberados (bloco 7.c.2).

### `java.lang.OutOfMemoryError` ou o `pyspark` fecha sozinho

A memória do driver acabou. As causas mais comuns neste roteiro: o shell aberto sem `--driver-memory 3g`, ou um `collect()` de um DataFrame grande. Abra o shell de novo e execute os blocos 2.c.1 e 3.d.1.

### Os tempos são muito diferentes dos do roteiro

Tempos variam, e na EC2 `t3.large` são de duas a três vezes os do roteiro (veja [Convenções](#convenções)). Compare a proporção entre duas medidas feitas na mesma sessão. Se tudo estiver muito mais lento, confira se não há outro `pyspark` ou `spark-submit` rodando ao mesmo tempo: com 2 núcleos, duas aplicações dividem a máquina.

### Recomeçar do zero

Apaga tudo o que você criou (Parquets e scripts). Os dados de `dados/infobarshop` são preservados:

<!-- executor: pular -->
```sh
cd ~/project
rm -rf saida jobs

```

## C. Execução local

O mesmo ambiente roda em qualquer máquina com Docker. A imagem é publicada para `linux/amd64` e `linux/arm64` (inclusive Macs com Apple Silicon). Reserve cerca de **8 GB de RAM** e **7 GB de disco**, que incluem a imagem, os dados gerados e os arquivos que você vai criar. No Docker Desktop, confira a memória em **Settings** > **Resources**.

Baixe o `compose.yaml` numa pasta vazia e inicialize o container (no Windows, use o terminal do **WSL** ou o **Git Bash**):

<!-- executor: pular -->
```sh
mkdir spark-advanced && cd spark-advanced
curl -sSO https://raw.githubusercontent.com/labzinho/spark-advanced-performance-demo/main/compose.yaml
docker compose up -d

```

Abra `http://localhost:8080`. A Spark UI fica em `http://localhost:8080/proxy/4040/jobs/` e o History Server em `http://localhost:8080/proxy/18080/`.

> **Atenção!** O `compose.yaml` limita o container a **2 CPUs** e 8 GB, como a EC2 do laboratório, para que o número de partições e de tasks bata com o roteiro. Com mais núcleos, o efeito do skew (seção 6) fica mais visível no tempo de relógio: remova a linha `cpus: 2` e compare.

> **Atenção!** Se você fez o [spark-intro-demo](https://github.com/labzinho/spark-intro-demo) na mesma máquina, o container dele tem o mesmo nome, `spark-lab`, e o Docker recusa criar o segundo (`container name "/spark-lab" is already in use`). Pare e renomeie o antigo antes, sem perder nada: `docker stop spark-lab && docker rename spark-lab spark-lab-intro`.

Os arquivos ficam dentro do container: `docker compose stop` preserva o trabalho; `docker compose down` apaga.

## D. As configurações usadas no roteiro

| Configuração | Padrão | O que controla | Seção |
|---|---|---|---|
| `spark.driver.memory` | 1g (na imagem) | memória do driver; no modo local, de todas as tasks | 2.a |
| `spark.sql.shuffle.partitions` | 200 | partições gravadas por um shuffle | 4.b |
| `spark.sql.adaptive.enabled` | true | liga o AQE | 4 |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | junta partições pequenas depois do shuffle | 4.b, 6.a |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MB | tamanho-alvo das partições do AQE | 4.b, 6.b |
| `spark.sql.adaptive.skewJoin.enabled` | true | divide partições com skew num sort-merge join | 6 |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256 MB | tamanho mínimo para uma partição ser considerada skew | 6.b |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB | maior tabela que o otimizador transmite num join | 5 |
| `spark.sql.join.preferSortMergeJoin` | true | prefere o sort-merge ao shuffle hash | 5.d |
| `spark.sql.files.maxPartitionBytes` | 128 MB | tamanho máximo de uma partição de leitura | 8.a |
| `spark.sql.files.openCostInBytes` | 4 MB | custo estimado de abrir um arquivo, somado ao planejar partições | 8.a |
