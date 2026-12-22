# PySUS–IBGE — Dengue, saneamento e clima em São Paulo

**Por que alguns municípios registram mais casos de dengue por habitante do que outros?** Uma taxa mais alta pode refletir maior transmissão, maior capacidade de identificar e notificar casos ou uma combinação das duas.

O projeto foi desenvolvido na disciplina SCC0957 — Prática de Ciência de Dados II, da USP São Carlos.

## Objetivo e recorte

Buscamos identificar padrões de dengue que mereçam investigação pelas equipes de vigilância. Comparamos os **645 municípios paulistas em 2010 e 2022**, anos em que os Censos oferecem dados municipais de população e saneamento.

- **Município por ano.** Relacionamos as taxas de casos confirmados e óbitos do SINAN, por município de residência, ao saneamento e à urbanização (IBGE/SIDRA), à oferta de saúde (CNES) e aos arranjos populacionais (REGIC).
- **Estado por mês.** Comparamos os casos registrados em São Paulo com a chuva, a temperatura e a umidade medidas pelas estações do INMET.
- **Município por mês.** Investigamos se é possível prever a taxa de notificações e a positividade entre fichas com exame conclusivo para o mês seguinte.

[Painel municipal em CSV](referencias/painel_capacidade.csv) · [Agrupamento dos municípios](notebooks/modelagem/agrupamento_municipal_sp.ipynb) · [Relatório de análise](notebooks/databricks/03_gold_agregacao_sinan_sidra_inmet.ipynb) · [Fluxo Databricks](#fluxo-databricks)

## Hipóteses

| Hipótese de trabalho | Como a investigamos |
| --- | --- |
| **Urbanização e saneamento.** Municípios onde o saneamento não acompanha a expansão urbana podem registrar taxas mais altas de dengue. | Usamos a proporção urbana e a cobertura de água, esgoto e coleta de lixo como indicadores indiretos de urbanização desordenada. Comparamos as taxas por faixa de cobertura de água e por perfil municipal. |
| **Chuva e transmissão.** Meses mais chuvosos podem ser seguidos por um aumento dos casos registrados. | Comparamos os casos confirmados em SP com a chuva do próprio mês e do mês anterior, dentro de cada ano. Também examinamos temperatura e umidade. |
| **Capacidade de notificação.** Municípios com maior oferta de saúde podem detectar e registrar mais casos, mesmo com transmissão semelhante. | Comparamos notificações por habitante e por estabelecimento, considerando o porte municipal, a cobertura de água e a oferta de leitos e estabelecimentos. |
| **Estabilidade da infraestrutura.** Se a cobertura de saneamento muda lentamente, os dados de um Censo podem representar os anos próximos. | **Hipótese em aberto.** Faltam observações comparáveis entre os dois Censos, separados por 12 anos. Usamos os dados de saneamento apenas nos anos em que foram medidos. |

A hipótese sobre a capacidade de notificação surgiu durante a análise e motivou a inclusão dos dados do CNES. [Hipóteses originais](https://github.com/Boemio/SCC0957-Pratica-de-Ciencia-de-Dados-II-Obsidian/blob/main/Descri%C3%A7%C3%A3o%20do%20Projeto/Hip%C3%B3teses%20adotadas%20no%20Projeto..md) · [Evolução das análises](https://github.com/Boemio/SCC0957-Pratica-de-Ciencia-de-Dados-II-Obsidian/blob/main/Relat%C3%B3rio%20Cont%C3%ADnuo/2026-12-09.md)

## O que os dados de 2022 mostram

Agrupamos os 645 municípios por seis indicadores de saneamento, urbanização e oferta de saúde. Entre as soluções de K-means avaliadas, a de **dois perfis** teve o maior índice de silhueta. Só depois de formar os grupos comparamos as taxas de dengue nos **628 municípios com pelo menos uma notificação**.

![Em 2022, o perfil de maior urbanização média teve mediana de 913 casos confirmados por 100 mil habitantes e taxa agregada de 743. No perfil de menor urbanização média, os valores foram 187 e 897, respectivamente.](referencias/perfis_dengue_sp_2022.png)

**A ordem dos perfis se inverte conforme a medida.** Na mediana das taxas municipais, cada cidade conta uma vez. Por esse critério, o perfil mais urbanizado teve 726 casos a mais por 100 mil habitantes. Na taxa agregada, as cidades maiores têm mais peso e o mesmo perfil teve 154 casos a menos por 100 mil. Como os perfis também diferem em saneamento e oferta de saúde, a comparação não isola o efeito da urbanização.

<details>
<summary>Como reproduzir a comparação com o CSV do repositório</summary>

Na raiz do projeto, abra o notebook local com Python 3.13+ e uv.

```bash
uv sync --locked
uv run jupyter lab notebooks/modelagem/agrupamento_municipal_sp.ipynb
```

O [notebook de agrupamento](notebooks/modelagem/agrupamento_municipal_sp.ipynb) seleciona 2022 no [painel municipal](referencias/painel_capacidade.csv). Ele padroniza a cobertura de água, esgoto e coleta de lixo, a proporção da população urbana e as taxas de estabelecimentos e leitos do SUS por 10 mil habitantes. Compara de dois a sete grupos com `random_state=42` e `n_init=20`. A solução com dois grupos atingiu silhueta de **0,4211**.

Para reproduzir as duas medidas, selecione em cada perfil as linhas com `tem_notificacao_registrada = true`. Preserve as taxas iguais a zero quando há notificações e nenhum caso confirmado. Calcule a mediana de `taxa_casos_confirmados_100k`. O gráfico acrescenta a taxa agregada, calculada nas mesmas linhas pela fórmula `100000 × soma(casos_confirmados) / soma(populacao)` usada em [`representatividade`](notebooks/databricks/indicadores_sp.py).

| Proporção urbana média do perfil completo | Municípios com notificação | Casos confirmados nesses municípios | População desses municípios |
| --- | ---: | ---: | ---: |
| 91,7% | 497 de 503 | 317.564 | 42.739.652 |
| 68,2% | 131 de 142 | 13.858 | 1.544.985 |

</details>

## Limitações

- **Registro e testagem.** Cada ficha do SINAN representa uma notificação. Pode haver duplicidade, subnotificação e diferenças de preenchimento. Um município sem ficha pode ter tido casos. A positividade se refere apenas às fichas com resultado laboratorial conclusivo.
- **Indicadores indiretos.** Medir o crescimento desordenado exigiria acompanhar a expansão das cidades. O CNES registra recursos de saúde que também podem atender moradores de outros municípios. A quantidade de leitos e estabelecimentos é apenas uma aproximação da capacidade de vigilância.
- **Comparação no tempo.** Os indicadores de saneamento de 2010 abrangem domicílios particulares permanentes. Em 2022, abrangem apenas os ocupados. As definições de gravidade do SINAN também mudaram e a presença de casos descartados varia entre arquivos. Por isso, priorizamos comparações dentro de cada ano.
- **Clima e território.** Há até 12 observações mensais por ano para todo o estado. A sazonalidade e as mudanças na rede de estações limitam a análise de defasagens. A média estadual não mostra as variações locais de chuva, e o painel não mede outras fontes de água acumulada, como reservatórios e vazamentos.
- **Alcance dos resultados.** As associações municipais são exploratórias. Elas não estabelecem causas nem estimam risco individual. Poucos eventos podem alterar muito as taxas em cidades pequenas, especialmente as de óbitos.
- **Previsão.** A avaliação é retrospectiva e usa os mesmos municípios em meses posteriores ao ajuste. Faltam métricas publicadas do período de teste para saber se os modelos superam as referências simples.

## Análises e métodos

- **Distribuição geográfica.** O índice de Moran mede quanto as taxas de municípios próximos se parecem. Os mapas LISA mostram onde se concentram taxas altas ou baixas. Também examinamos a relação entre a taxa local e o saneamento dos vizinhos. [Análise espacial com PySAL](notebooks/databricks/03_gold_correlacoes_geograficas_pysal_sp.py)
- **Saneamento, clima e vigilância.** Exploramos relações lineares e não lineares, comparamos municípios por porte e verificamos a cobertura dos dados meteorológicos antes de relacioná-los aos registros de dengue. [Correlações](notebooks/databricks/03_gold_correlacoes_sp.py) · [Análise por estratos](notebooks/databricks/03_gold_agregacao_sinan_sidra_inmet.ipynb)
- **Previsão mensal.** Comparamos uma regressão de Poisson para notificações por 100 mil habitantes com a taxa do mês anterior. Para a positividade, comparamos uma regressão logística com a proporção de positivos no período de treino. O código gera mapas das estimativas e de sua incerteza. [Modelos municipais](notebooks/databricks/modelos_municipais.py) · [Avaliação e mapas](notebooks/databricks/03_gold_modelos_risco_sp.py)

<details>
<summary>Critérios dos grupos, medidas de associação e avaliação temporal</summary>

- **Coortes de dengue.** O notebook SINAN distingue o diagnóstico final, a ficha notificada e o resultado informado de IgM, NS1, RT-PCR ou isolamento viral. Um positivo e um negativo na mesma ficha formam o grupo discordante. A análise de raça/cor e sexo usa como denominador as fichas com pelo menos um exame negativo e nenhum positivo, por residência em SP e ano civil. O número de testados decorre dos campos preenchidos em cada fonte. A Silver publica a auditoria de todas as categorias laboratoriais, o perfil negativo e os quartis do intervalo entre início de sintomas e óbito. A exploração local também examina o antecedente de dengue nos arquivos até 2006 que continham esse campo.
- **Representatividade e saneamento.** O notebook agregado mostra a participação de cada estrato na população, nos municípios e nas notificações, as taxas ponderadas pela população e a carga por estabelecimento. Os estratos de porte usam limites fixos de 20 mil e 100 mil habitantes. Os quintis de água usam os valores do respectivo Censo, preservando as diferenças de definição. São recortes descritivos para investigar relações que podem mudar de direção. O número de estabelecimentos é uma aproximação da capacidade assistencial. O SINAN local informa também as unidades que efetivamente notificaram e o preenchimento de seu identificador.
- **Infraestrutura.** ST, LT, EQ e SR do CNES medem estabelecimentos, leitos existentes/SUS, equipamentos em uso e combinações de unidade, serviço e classe. A competência de janeiro fixa uma mesma fotografia no início de cada ano. Recursos cadastrados medem oferta local e podem atender residentes de outros municípios. A REGIC 2018 fornece o núcleo operacional do arranjo e os demais integrantes como aproximação das cidades-satélites. A classificação fixa é usada apenas para descrever os territórios. Para reconstruir o CSV e o manifesto a partir dos DBC e da tabela original do IBGE, execute `uv run python -m utils.infraestrutura_sp`. [Transferência do DATASUS](https://datasus.saude.gov.br/transferencia-de-arquivos/) · [REGIC do IBGE](https://www.ibge.gov.br/geociencias/organizacao-do-territorio/redes-e-fluxos-geograficos/15798-regioes-de-influencia-das-cidades.html).
- **Medidas.** Com dez ou mais pares finitos e variação nas duas séries, calculamos Pearson, Spearman, covariância amostral e informação mútua empírica em nats por classes de quantis. As fronteiras respeitam empates. O D de Kolmogorov–Smirnov compara o desfecho em dois grupos definidos pela mediana da variável de interesse, com pelo menos três observações em cada grupo. Valores indefinidos ficam ausentes. A exploração local examina a chuva por UF em janelas completas de 7 e 28 dias e com antecedentes de 1 e 28 dias. Faltam datas de implementação de políticas públicas para estimar seus efeitos.
- **Previsão e mapas.** O modelo de notificações usa a taxa do mês anterior, a sazonalidade e a população como peso. O modelo de positividade acrescenta indicadores assistenciais. O ajuste usa fevereiro a dezembro de 2010, a calibração usa fevereiro a junho de 2022 e o teste usa julho a dezembro de 2022. O erro absoluto no período de calibração define faixas nominais de 90% por porte municipal. O relatório calcula a cobertura observada, o erro absoluto médio para notificações, o escore de Brier e a AUC para positividade. O Censo anual fornece o denominador retrospectivo. Transferências entre municípios e atrasos de notificação limitam a aplicação em tempo real. No notebook de risco, `mes_mapa` seleciona o mês e `destino_risco` permite exportar mapas HTML, previsões, métricas e coeficientes para um Volume.

</details>

## Fluxo Databricks

Os [notebooks](notebooks/databricks/) usam PySpark e Spark SQL. A Landing recebe os arquivos em volumes do Unity Catalog no Amazon S3. A Bronze registra as entradas, a Silver padroniza chaves e produz os painéis em Delta Lake, e a Gold gera relatórios e mapas.

O [job de onze tarefas](jobs/sinan_sidra_inmet_agregacao_sp.job.json) cobre Bronze, Silver, agregação e modelos. A configuração do ambiente, as conferências da Landing e as análises complementares são etapas separadas. Ao importar o JSON, ajuste o prefixo dos caminhos do workspace.

<details>
<summary>Notebooks por camada e dependências de execução</summary>

O prefixo indica a camada (`00_landing`, `01_bronze`, `02_silver`, `03_gold`). As dependências determinam a ordem dentro de cada camada.

| Etapa | Notebook | Dependência |
|---|---|---|
| Configuração | `setup_ambiente.ipynb` | Unity Catalog, credencial e localização externa S3 |
| Conferência das entradas | `00_landing_validar_sinan.py`, `00_landing_validar_inmet.py` | Volumes e arquivos |
| Bronze | `01_bronze_sidra.ipynb`, `01_bronze_sinan_sp.py`, `01_bronze_inmet_sp.py` | API SIDRA e Landing |
| Silver SIDRA | `02_silver_sidra.ipynb` | Bronze SIDRA e auxiliar `02_silver_padronizar_municipios.ipynb` |
| Silver SINAN | `02_silver_sinan_sp.py` | Bronze SINAN e Silver SIDRA |
| Infraestrutura de saúde | `02_silver_infraestrutura_sp.py` | Referência municipal CNES e REGIC na Landing |
| Silver INMET | `02_silver_inmet_sp.py` | Bronze INMET |
| Painel municipal | `02_silver_dengue_sidra_sp.py` | Silver SINAN e SIDRA |
| Painel mensal | `02_silver_dengue_clima_sp.py` | Silver SINAN, SIDRA e INMET |
| Relatório Gold | `03_gold_agregacao_sinan_sidra_inmet.ipynb` | Painéis municipal, mensal, laboratorial e infraestrutura |
| Modelos e mapas de risco | `03_gold_modelos_risco_sp.py` | Silver municipal, laboratorial e infraestrutura |
| Análises complementares | `03_gold_correlacoes_sp.py`, `03_gold_correlacoes_geograficas_pysal_sp.py` | Painéis municipal e mensal para correlações e apenas o municipal para a análise espacial |

</details>

<details>
<summary>Configuração do ambiente, arquivos de entrada e parâmetros do job</summary>

### Preparação e execução

1. Importe os notebooks na mesma pasta do workspace, incluindo os auxiliares `setup_pipeline.py`, `indicadores_sp.py` e `modelos_municipais.py`, carregados por `%run`.
2. Execute `setup_ambiente`. A identidade executora precisa poder criar catálogo/schemas/volumes, ler a Landing e escrever tabelas. A credencial e a localização externa S3 devem estar configuradas previamente. `DESTINATARIO` é opcional e concede leitura na Silver depois da criação dos objetos.
   Copie os dois arquivos de [referências municipais CNES](referencias/cnes/) para `/Volumes/dengue_sus/landing/cnes/`. O CSV agregado ocupa cerca de 63 KB. O manifesto identifica as fontes e verifica o conteúdo na carga.
3. Disponibilize os seis Parquets SINAN de 2009–2011 e 2021–2023 (`DENGBR09.parquet` a `DENGBR11.parquet` e `DENGBR21.parquet` a `DENGBR23.parquet`) em `/Volumes/dengue_sus/landing/sinan_s3/`. Copie junto `manifesto_download.json`, quando disponível. A Bronze verifica checksum, nome, origem e contagem e rejeita coortes misturadas.
4. Disponibilize `INMET_dataset_agregado.csv` em `/Volumes/dengue_sus/landing/inmet/`, junto do manifesto `INMET_dataset_agregado.publication.json` da mesma publicação. Uma marca `.publication.json.pending` bloqueia a carga. Para reproduzir o CSV, extraia os arquivos de 2010, 2011, 2022 e 2023 em subpastas anuais de `data/inmet_bruto/` e execute `uv run python -m utils.inmet_pipeline data/inmet_bruto --csv-output data/INMET_dataset_agregado.csv`. A leitura de 00:00 de 1º de janeiro completa a chuva de 31 de dezembro do ano anterior. [Dados históricos do INMET](https://portal.inmet.gov.br/dadoshistoricos).
5. Execute as conferências Landing. A conferência do SINAN usa 2010 por padrão. A Bronze verifica também os quatro arquivos vizinhos para reconstruir o calendário. Arquivos sem manifesto recebem checksum de conteúdo e indicação **`manifesto_verificado=false`**. A origem histórica fica sem verificação.
6. Preencha o parâmetro de job **`versao_codigo`** com a revisão dos notebooks importados, por exemplo um commit ou identificador de revisão local. O operador declara a revisão do código no workspace. `execucao_id` recebe `{{job.run_id}}`.
7. Para execução manual, preencha os widgets `execucao_id` e `versao_codigo` com os mesmos valores em todas as tarefas. Use um identificador novo para cada carga completa. Tabelas antigas sem metadados exigem uma nova carga desde a Bronze.
8. Confira as validações e auditorias antes de interpretar os resultados. Para executar somente a Gold sobre uma carga existente, reutilize a identificação dessa carga. Após reexecutar um produtor, reexecute seus consumidores.

As configurações serverless existentes usam ambiente 6. As células `%pip` fixam versões dos pacotes instalados pelos notebooks no Databricks. O `uv.lock` configura o ambiente **local**. A resolução dessas dependências e a execução integral precisam ser verificadas no compute de destino.

A conferência Landing INMET usa `/Volumes/dengue_sus/landing/inmet/_validacao/conexao.csv`. Antes de executar `00_landing_validar_inmet`, envie esse arquivo com o conteúdo abaixo.

```csv
id;fonte
1;INMET
2;INMET
```

</details>

<details>
<summary>Regras de qualidade, rastreabilidade e exportação</summary>

### Contratos e consistência

- **SINAN.** O painel anual usa município de residência e ano do arquivo, com uma notificação por linha na origem e sem deduplicação de pessoas. Confirmados exigem classificação do período e `CRITERIO` 1 ou 2. Casos graves usam as classes 2, 3 e 4 em 2010 e 11 e 12 em 2022. Óbitos por dengue são confirmados com `EVOLUCAO=2`. O painel mensal com clima reúne as notificações pela data civil, incluindo entradas dos arquivos vizinhos. Os relatórios comparam confirmados e óbitos. A contagem bruta depende da presença de descartados na fonte e a gravidade é tabulada por definição clínica de cada ano.
- **Ausências.** Campos `*_desconhecidos` distinguem registros indeterminados das contagens elegíveis. A evolução é conhecida nos códigos finais 1, 2 e 3. Entre confirmados, evolução ignorada, em investigação, inválida ou vazia entra na incerteza do óbito. A letalidade entre confirmados com evolução conhecida é acompanhada da cobertura desse denominador. Fonte anual vazia bloqueia o processamento. Para municípios sem ficha vinculada, o painel preenche as contagens com zero e registra `tem_notificacao_registrada = false`.
- **SIDRA.** A população do respectivo Censo serve como denominador. A grade exige 645 municípios por ano e preserva as categorias de saneamento de cada Censo.
- **INMET.** Por estação e dia UTC, a chuva exige 24 leituras válidas e as médias de temperatura e umidade exigem pelo menos 18. A chuva mensal exige todos os dias válidos e as médias mensais exigem 80%. A leitura de 00:00 do ano seguinte completa o dia anterior quando existe. A Silver diária registra os WMO utilizados por variável e o painel mensal informa o mínimo e a média diária de estações válidas para cada medida.
- **Análise espacial.** Usamos a malha de 2022 em ambos os anos, taxas brutas, os oito vizinhos mais próximos (KNN) com pesos padronizados por linha, 9.999 permutações e semente 42. LISA usa `alternative="folded"` para o teste bilateral pela distância à média das permutações. O Moran global usa a mesma regra antes do ajuste de Benjamini–Hochberg (BH).

`setup_pipeline` registra execução, revisão declarada, fontes e versões Delta em `userMetadata` no histórico das tabelas existentes. Os consumidores verificam se todas as saídas do produtor pertencem ao mesmo lote, fixam as versões lidas e recusam entradas substituídas ou inconsistentes. **A gravação é atômica por tabela.** Uma falha parcial pode deixar tabelas de lotes diferentes, sem reversão automática do conjunto. Os leitores do projeto bloqueiam essa combinação. Leitores externos precisam aplicar as mesmas verificações. Evite cargas manuais concorrentes sobre as mesmas tabelas.

A Gold é uma camada de relatórios, sem novas tabelas de controle ou tabelas Gold. Configure `DESTINO` no notebook de agregação para exportar CSV, HTML e metadados para um Volume. Cada exportação cria uma pasta nova e grava `_SUCCESS` por último. Pastas sem essa marca estão incompletas. Sem `DESTINO`, os resultados ficam apenas na sessão.

</details>

## Reprodução local e histórico

O [painel municipal](referencias/painel_capacidade.csv) e as [referências do CNES](referencias/cnes/) estão versionados. Para conferir o processamento local, use Python 3.13+ e as dependências de [pyproject.toml](pyproject.toml) e [uv.lock](uv.lock).

```bash
uv sync --locked
uv run python -m unittest discover -s tests -v
```

<details>
<summary>Processamento nacional de 2000 a 2023 e reconciliação do SINAN</summary>

O fluxo nacional histórico usa PySUS e Polars. Para refazê-lo, execute na raiz do projeto com acesso às fontes.

```bash
uv run python -m utils.deng_download --start 2000 --end 2023
uv run python -m utils.analysis_pipeline --refresh-ibge --allow-undated
```

Os dados brutos ficam em `data/raw/sinan/` e os resultados em `data/processados/`, fora do Git. Se os brutos estiverem apenas em `sinan/`, o projeto também reconhece essa organização e os painéis em `sinan/processados/`. O download registra coorte e checksums, usa DadosGov e complementa 2007–2009 e 2012 com CSVs oficiais. FTP é opção explícita de outra coorte. `--allow-undated` preserva datas ilegíveis no ano-fonte com auditoria.

Com os seis arquivos SINAN do recorte paulista e a grade populacional disponíveis, execute `uv run python -m utils.reconcile_databricks`. A reconciliação distingue ano-fonte e mês civil, contabiliza as contribuições dos arquivos vizinhos e produz `reconciliacao_contratos_sp.csv` e um JSON de checksums. Os argumentos `--sinan`, `--populacao` e `--output` permitem outros caminhos.

O histórico nacional confirma os casos pela classificação, enquanto a Silver de SP exige também o critério de confirmação. A integração mensal local pode incorporar outros anos-fonte e a agregação climática usa um painel fixo de estações. A análise espacial local usa o ajuste de Benjamini–Yekutieli (BY), LISA bilateral, 999 permutações por padrão e análises de sensibilidade à população. Essas escolhas limitam a comparação direta dos coeficientes nacionais com os de SP.

Os geradores legados `create_analysis_notebooks` e `create_spatial_notebook` apontam para notebooks retirados. Para reproduzir as análises, use os notebooks atuais.

</details>

## Documentação e colaboração

As notas de pesquisa, atas e decisões metodológicas ficam no [repositório do relatório em Obsidian](https://github.com/Boemio/SCC0957-Pratica-de-Ciencia-de-Dados-II-Obsidian). As notas datadas descrevem o estágio do projeto em cada ocasião.

Os notebooks são preparados localmente e importados, validados e versionados pelo Databricks. Na sincronização posterior, preserve as alterações locais pendentes.
