# Diagramas

Cada imagem do tutorial existe em dois formatos, com o mesmo nome:

- **`.svg`**: a imagem que aparece no README.
- **`.excalidraw`**: a cena editável. Abra em [excalidraw.com](https://excalidraw.com) (menu **Abrir**, ou arraste o arquivo para a página) para editar ou desenhar por cima durante a aula.

Paleta:

| Cor | Traço / fundo | Usada para |
|---|---|---|
| laranja | `#e8590c` / `#ffe8cc` | o Spark (núcleo, shuffle, o executor na JVM) |
| azul | `#1971c2` / `#d0ebff` | o driver, os clientes e o Python |
| verde | `#2f9e44` / `#d3f9d8` | tasks, executores e o caminho bom (✓) |
| roxo | `#6741d9` / `#e5dbff` | agregações, ordenações e o cache |
| ciano | `#0c8599` / `#c5f6fa` | armazenamento (arquivos, S3) |
| cinza | `#868e96` / `#f1f3f5` | o que fica parado, não é usado ou foi descartado |
| vermelho | `#e03131` / `#ffe3e3` | o problema: skew, arquivos pequenos (✗) |
| amarelo-claro | `#fff9db` | notas |

Os textos usam o tom escuro de cada cor (por exemplo, `#9c3a06` no lugar do `#e8590c`), para manter o contraste sobre fundo claro. A cor nunca é a única pista: o que está destacado também leva um ✓, e o que foi pulado, um ✗ ou um rótulo.

## Legibilidade

O GitHub mostra o README numa coluna de cerca de 880 px e reduz as imagens mais largas. Por isso, todo SVG tem no máximo 1200 px de largura e nenhum texto abaixo de 20 px (cerca de 15 px na tela). O `export-all.mjs` confere as duas regras e falha se alguma for violada. Ele também grava em `gerador/prev/` uma prévia de cada diagrama a 880 px, para conferir antes do commit.

```bash
grep -o 'font-size="[0-9.]*' *.svg | sort -t'"' -k2 -n | head -1   # menor fonte
grep -o '<svg[^>]*width="[0-9.]*' *.svg | grep -o 'width="[0-9.]*'  # larguras
```

| Arquivo | Seção | Conteúdo |
|---|---|---|
| `01a-para-onde-vai-o-tempo` | 1.a | tasks de dois stages no tempo: a task com skew segura o stage, e o shuffle separa os stages |
| `03a-plano-fisico` | 3.b | o plano físico da consulta de faturamento, de baixo para cima, com notas sobre cada operador |
| `04a-aqe` | 4.a | as três ações da Adaptive Query Execution: juntar partições, trocar o join e dividir o skew |
| `05a-estrategias-de-join` | 5.a | broadcast hash join (sem shuffle do lado grande) e sort-merge join (shuffle dos dois lados) |
| `06a-skew` | 6.a | o tamanho das partições de um join por cliente, e o efeito da partição pesada num cluster |
| `06b-salting` | 6.d | a chave do Atacadão dividida em 8 sais, com a linha do cliente replicada para cada um |
| `07a-cache` | 7.d | as mesmas consultas sem cache e com cache |
| `08a-arquivos` | 8.b, 8.d | 500 arquivos pequenos contra 4 compactados; os arquivos de um `partitionBy` com e sem `repartition` |
| `09a-udfs` | 9.d | o caminho dos dados numa UDF Python, numa pandas UDF e numa função nativa |
| `10a-window` | 10.a | partição, ordem e moldura de uma janela: o ranking por UF e o acumulado |

## Gerador

As cenas são geradas por código, em [`gerador/`](gerador/): uma cena por arquivo em `gerador/scenes/`, montada com a API de skeleton do Excalidraw e exportada pelo próprio Excalidraw num Chromium headless (Playwright). O Excalidraw vem do npm e é empacotado localmente com o esbuild, sem CDN.

```bash
cd diagramas/gerador && npm install
node export-all.mjs "$PWD/.."                          # todos
node export-all.mjs "$PWD/.." 06a-skew              # só um
```

Sem Node na máquina, o mesmo pela imagem oficial do Playwright:

```bash
cd diagramas
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD":/work -w /work/gerador \
  mcr.microsoft.com/playwright:v1.65.2-noble \
  bash -c 'npm install --no-audit --no-fund && node export-all.mjs /work'
```

Se o Playwright não achar o navegador, aponte para um Chromium instalado: `CHROMIUM=/caminho/do/chromium node export-all.mjs "$PWD/.."`.
