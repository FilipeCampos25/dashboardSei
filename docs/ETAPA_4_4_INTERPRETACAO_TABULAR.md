# Etapa 4.4 — Interpretação de campos estruturados e tabelas documentais

**Status `IMPLEMENTED`, aguardando revisão humana.** A Etapa 4.3 foi conferida e registrada como `VALIDATED` em seu relatório, com as alterações no diretório de trabalho conforme a decisão de mantê-la sem commit. O diagnóstico começou pelos inventários das [Etapas 3.3](ETAPA_3_3_VALIDACAO_INTEGRADA_CANONICA.md), [4.1](ETAPA_4_1_NORMALIZACAO_MONETARIA.md), [4.2](ETAPA_4_2_IDENTIFICACAO_DOCUMENTAL_INSTITUCIONAL.md) e [4.3](ETAPA_4_3_NORMALIZACAO_TEMPORAL.md) e comparou os mesmos snapshots antes e depois desta etapa.

## Fluxo das tabelas

| Ponto | Representação, uso e limites |
| --- | --- |
| Captura HTML e Bronze | `document_text_extractor` salva `snapshot.text` e `snapshot.tables[].rows`. As linhas e células são listas ordenadas de strings, inclusive células vazias. As consultas DOM usam descendentes `tr`, `th` e `td`. Uma tabela aninhada pode aparecer tanto na anfitriã quanto como tabela própria, com texto e células repetidos na anfitriã. A captura não armazena `rowspan`, `colspan`, hierarquia DOM ou distinção `th`/`td`. O primeiro grupo de larguras é observável. A grade visual original é indeterminada quando os grupos têm larguras diferentes. |
| Captura PDF e DOCX | PDF nativo concatena texto por página. DOCX preserva quebras de parágrafo após remover tags OOXML. O fallback preenche `text` e deixa `tables` vazio. Os 15 PDFs e sete DOCX da amostra oferecem evidência textual. Nenhum dos 88 snapshots tem modo `pdf_ocr`. |
| PT | O coletor bruto lê rótulos de datas no texto e em tabelas. A normalização interpreta rótulos de prazo, precisão, cadastros e sequências de metas e ações. O CSV guarda `metas_raw` e `acoes_raw` como resumos, enquanto `execution_entries` do V2 guarda relações e coordenadas observáveis. O reprocessamento individual passa a incluir as mesmas entradas V2 quando a estrutura as sustenta. |
| ACT | A qualificação de partícipes admite rótulo e valor na linha da tabela. Na baseline, o texto fornece a maior parte dos campos do instrumento. Em `document:2966550`, as tabelas 5 e 6 contêm o cronograma e os resultados do plano anexo. O ACT usa objeto, partícipes e cláusulas próprias, e seu contrato não prevê a projeção das linhas do anexo. |
| TED | A leitura existente de número e ano, unidades, valor global, vigência e seções reconhece rótulos, cabeçalhos horizontais e verticais ou cláusulas. `plano_aplicacao` e `cronograma_desembolso` são campos documentais descritivos, exportados no legado e no V2. O diagnóstico guarda valor, trecho bruto, regra e origem. As tabelas de classificação orçamentária que apenas informam natureza e total por natureza ficam no snapshot. A classificação funcional e o plano de aplicação representam conceitos documentais distintos. |
| Administrativo | A datação aceita pares de rótulo e valor e texto contextual. As tabelas de assinatura e rodapé são utilizadas por meio do texto correspondente. O quadro `Servidor / Setor / Formação` de `document:4741942`, tabela 1, descreve composição de equipe e carece de campo correspondente no perfil administrativo atual. |
| Silver, Gold e V2 | Silver retém o snapshot e os diagnósticos. Os exportadores reavaliam os candidatos e usam as políticas de publicação existentes. O V2 guarda identidades e `FieldEvidence`. A coordenada de TED é indexada a partir de 1. A de `execution_entries` do PT mantém a convenção existente a partir de 0. A numeração usada neste relatório começa em 1. |

## Cobertura do inventário

| Família | Snapshots | HTML | PDF nativo | DOCX | Snapshots com tabelas | Tabelas | Tabelas de largura variável |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| PT | 36 | 26 | 5 | 5 | 16 | 204 | 48 |
| ACT | 19 | 11 | 6 | 2 | 8 | 56 | 2 |
| TED | 10 | 7 | 3 | 0 | 7 | 113 | 9 |
| Administrativo | 23 | 22 | 1 | 0 | 21 | 63 | 0 |
| **Total** | **88** | **66** | **15** | **7** | **52** | **436** | **59** |

As 436 entradas são tabelas capturadas, incluindo invólucros de diagramação, rodapés, cláusulas de uma coluna e ocorrências repetidas em capturas da mesma identidade. As posições e dimensões por captura estão no apêndice. O inventário local `_tmp_etapa_3_3/inventario_tabular_44_privado.json` contém as 88 capturas, células brutas, campos candidatos e evidências V2 localizadas. Ele fica fora do Git porque reproduz conteúdo documental. A ausência de coordenada no V2 pode indicar leitura legítima pelo texto, como ocorre em vários objetos e assinaturas. A ausência do próprio conteúdo ou de uma grade recuperável está indicada separadamente.

### Aproveitamento confirmado e limites

| Estrutura e exemplo | Campos e evidência |
| --- | --- |
| Cadastro de vários partícipes em PT `document:7366691`, tabelas 1–2 | O vínculo `Unidade` e `CNPJ` de cada linha pertence ao próprio partícipe. A PRF da tabela 2 alimenta `parceiro`. CNPJ, representantes e dados de contato permanecem no documento. O contrato atual de PT tem parceiro singular. |
| Cadastro TED `document:3554312`, seção 1 | Cabeçalhos e linhas dos papéis descentralizador e descentralizado preservam ambas as unidades. Os códigos de UG continuam distintos dos nomes institucionais. O número `12/2020` vem da identificação documental. |
| Valor explícito, plano e desembolso TED | A seção `Valor do TED` alimenta `valor_global`. `document:3554312` já aproveitava o quadro `Data / Natureza da Despesa / Valor` na tabela 9 e `Natureza da Despesa / Custo Indireto / Valor Previsto` na tabela 8. `document:4962706` já aproveitava o plano da tabela 9. Os três valores recebem agora referência estrutural à própria tabela. |
| Natureza, exercícios e totais TED | `document:6254200`, tabelas 7–8, contém natureza, `ANO 1` a `ANO 3` e `Total por Natureza`. `document:6965090`, tabelas 7–8, contém natureza e `Total por Natureza`. `document:8080147`, tabelas 7–8, contém classificação funcional e orçamentária. Esses quadros são evidência de classificação e seu detalhamento tabular fica disponível no snapshot. |
| Metas, etapas, resultados e períodos PT | Os cabeçalhos e linhas retangulares, incluindo `document:10342499`, permitem vincular meta, ação, responsável e período. Quadros com cabeçalhos agrupados, indicadores em subcolunas e continuações sem posição original confirmável são preservados como resumos documentais. O contrato V2 atual comporta uma célula por campo em cada entrada. |
| Validade mensal, anual e dia completo | O PT `document:6872406` mantém `01/2023` e `01/2028`. `document:1028007` mantém a granularidade anual. `attachment:4748843` mantém `05/11/2025` a `05/11/2030` como execução. Em `document:3554312`, dezembro/2020 e dezembro/2022 continuam explícitos, com cálculo de vigência em evidência distinta. |
| Texto e tabela | As representações duplicadas continuam sujeitas à resolução de cada campo. As associações monetárias globais e as datas administrativas conservam o diagnóstico de equivalência ou conflito. A nova variante de desembolso é usada quando o extrator existente não fornece seção. A comparação offline não encontrou uma seção concorrente no caso recuperado. |

## Alterações por evidência

### PT

A origem das associações incorretas era o uso do índice do cabeçalho diretamente sobre qualquer linha de dados. Alguns quadros registram a meta em duas células sob o mesmo cabeçalho. Outros têm grupos de colunas e continuações encurtadas. No Gold `document:6256890`, a primeira linha tinha sete células para cinco rótulos. O campo ação recebia a descrição da meta e o campo responsável recebia a ação. Nas linhas curtas, conteúdos de ação e período chegavam a ser projetados em outros campos. As oito entradas com grade indeterminada foram retiradas do sidecar Gold. A descrição original continua em `metas_raw` e `acoes_raw`.

O normalizador mantém relações em quadros retangulares e reconhece o caso recorrente em que todas as linhas começam com um ordinal sequencial seguido pela descrição da meta. A regra exige o mesmo deslocamento em todo esse quadro. Células vazias permanecem vazias. Cabeçalhos repetidos para o mesmo papel deixam esse papel sem associação singular. O replay individual registrou 28 linhas apoiadas por coordenadas e vinculadas às identidades recuperadas.

| Processo e documento | Tabela, alteração e evidência |
| --- | --- |
| `60090.000269/2020-16` · `document:5123898` | T16, cinco linhas. Cada linha tem ordinal, descrição da meta, ação, responsável, período e situação. Na primeira linha, a ação passava pela coluna 2, descrição da meta. Agora vem da coluna 3, `Identificação, quantificação e qualificação…`. O responsável e o período vêm das colunas 4 e 5. |
| `60090.000572/2024-34` · `document:8975747` | T14, dez linhas. O ordinal ocupa a primeira célula de todas as linhas. Na primeira, a meta passa do ordinal ao texto na coluna 2. A ação `Coletar e processar dados…`, o responsável `CENSIPAM / UFAM` e o período `julho/2025 - dezembro/2026` vêm das colunas 3, 4 e 5. |
| `60090.000590/2026-88` · `document:10342499` | T5, cinco linhas, com `Nº` explícito no cabeçalho e largura constante. `RESPONSÁVEIS E VINCULAÇÃO SETORIAL` já delimitava a coluna 4. A grafia plural passa a alimentar `responsavel`. |
| `60090.001393/2025-03` · `document:9705966` | T11, oito linhas. Mesma relação ordinal e descrição. A primeira ação `Elaborar, revisar e assinar…`, o responsável `IME / Censipam` e `JAN 2026` vêm das colunas 3 a 5. Os períodos continuam como valores brutos do cronograma. |
| `60090.000445/2023-54` · `document:7384414` e `60090.001126/2022-85` · `document:7253415` | T14 e T15, respectivamente. `1S \| 2S \| 1S \| 2S` saiu de `acoes_raw`, pois encabeça as colunas de semestre sob os anos. As linhas de ações foram conservadas. |
| `60092.000208/2017-25` · `document:820799` e `60093.000587/2017-43` · `document:1028007` | T3 em ambos. `UNIDADE \| QUANTIDADE \| INÍCIO <ano> \| TÉRMINO <ano>` saiu de `acoes_raw`, pois forma o segundo cabeçalho de indicador e cronograma. Os anos e as linhas de atividade permanecem na evidência original. |

Além do Gold `6256890`, a comparação direta do normalizador detectou grade insuficiente para `7366691` (T14), `7384414` (T14), `7253415` (T15), `820799` (T3), `9017637` (T11), `7034370` (T16–17), `1028007` (T3) e `6872406` (T1). Os resumos legados continuam disponíveis, com as quatro remoções de cabeçalho da tabela acima. Esses quadros incluem relações plausíveis que dependeriam de confirmar extensão de células, subcolunas ou preenchimento omitido. A tabela acadêmica T2 de `6220120` segue como resumo porque sua estrutura capturada carece de uma coluna inequívoca de meta.

### TED

| Processo e documento | Campo e alteração | Evidência |
| --- | --- | --- |
| `60090.000777/2021-77` · `document:4962706` | `cronograma_desembolso` vazio → seção presente no CSV e V2, com origem `snapshot.tables[7]`. | T7, seis linhas. Os cabeçalhos `PERÍODO / VALOR CAPITAL (R$) / VALOR CUSTEIO (R$) / TOTAL DESEMBOLSO (R$)` e `ND / VALOR (ND) / ND / VALOR (ND) / TOTAL (R$)` identificam o conceito. O extrator anterior procurava o título da seção ou `Data / Natureza / Valor`. As linhas NOV 2021, ABR 2022 e ABR 2023 registram, na célula final, R$ 3.696.000,00, R$ 3.454.000,00 e R$ 2.545.000,00. O total observado é R$ 9.695.000,00. As colunas de capital, custeio e total permanecem na ordem capturada, inclusive a célula vazia da última linha. |
| `60090.000777/2021-77` · `document:4962706` e `60092.000266/2020-54` · `document:3554312` | `plano_aplicacao` mantém o valor, com coordenadas de tabela antes ausentes. O `cronograma_desembolso` de `3554312` também mantém o valor e ganha coordenada. | T9 de `4962706`, T8 de `3554312` para o plano e T9 de `3554312` para o cronograma. O V2 guarda a origem por documento e os limites de linha no trecho bruto. |

O total do cronograma é evidência daquele quadro. O valor global segue a regra existente e conserva sua própria evidência. O novo extrator usa o índice real de `snapshot.tables` mesmo que uma tabela anterior esteja vazia. A mesma indexação vale para a evidência institucional, de identificação e de vigência do TED. A baseline tinha zero tabelas sem linhas. A regressão de índice foi confirmada com uma fixture que reproduz a lacuna.

## Publicação, regressão e integridade

| Saída | Etapa 4.3 | Etapa 4.4 |
| --- | ---: | ---: |
| PT Gold | 2 | 2 |
| ACT Gold | 7 | 7 |
| TED Gold legado | 8 | 8 |
| Vencedores canônicos TED V2 | 7 | 7 |
| Administrativos publicados | 22 | 22 |

A comparação dos 88 registros individuais e das exportações preservou identidades, elegibilidade e vencedores. Os cabeçalhos CSV e os contratos V2 permaneceram compatíveis. ACT e administrativo tiveram saídas semanticamente iguais. Os campos institucionais de INPE, IFRO e EMA e as unidades TED foram preservados. O TED `60090.000453/2017-52` manteve R$ 3.587.600,00 no legado e abstenção canônica V2. `60092.000266/2020-54` manteve `12/2020`. Os campos temporais e suas evidências permaneceram equivalentes, inclusive granularidade mensal e anual, assinaturas ambíguas, prazos de execução e valores de vigência declarados e calculados. Os dois PTs que voltaram a Silver na Etapa 4.3 mantiveram esse estado.

Os dois replays reprocessaram 88 snapshots cada, com quatro JSONs auxiliares sem família e zero falhas de reprocessamento. Os 131 artefatos da árvore e os 88 envelopes foram semanticamente equivalentes em ordens opostas. Os SHA-256 individuais dos 121 arquivos protegidos conferiram com o inventário histórico. Digest consolidado `f6f14994f6160aa6ebfa7a139bf2fcc4ae9dd9a2d8427ce7fe41fde1abb9a3be`.

Na árvore portável pós-exportação, o validador conferiu **1.528 ocorrências em 26 arquivos**, com **98 destinos distintos**, zero quebras, zero divergências de hash dos destinos e zero mudanças canônicas após realocação. A diferença ante as 1.555 ocorrências da Etapa 4.3 corresponde a 31 caminhos de evidências retiradas das oito entradas PT sem associação segura e quatro referências TED acrescentadas. Os 98 destinos permanecem. A auditoria separada dos 88 envelopes verificou 1.325 ocorrências de referência e conferiu o conteúdo das células de execução PT contra as coordenadas publicadas. Ao partir da árvore já exportada, o verificador processa 94 JSONs documentais, incluindo seis cópias de publicação ACT, e encontra oito auxiliares sem família. A coleta congelada tem 88 snapshots.

## Arquivos e testes

| Arquivo | Alteração |
| --- | --- |
| `backend/app/services/pt_normalizer.py` | Alinhamento comprovável dos quadros de execução, abstenção em grades ambíguas e remoção de cabeçalhos dos resumos de ações. |
| `backend/app/services/ted_normalizer.py` | Desembolso com dois cabeçalhos e referência real às tabelas financeiras e às demais ocorrências tabulares já reconhecidas. |
| `backend/app/services/offline_reprocessor.py` | Projeção de entradas PT e evidências financeiras TED no replay individual, com as identidades recuperadas. |
| `tests/test_pt_execution_structure.py`, `tests/test_ted_tabular_sections.py` | Oito regressões com dados sintéticos. Cobrem colunas deslocadas e repetidas, continuações, cabeçalhos múltiplos, vazios, natureza orçamentária distinta de desembolso, total, precisão mensal e localização V2. |

A suíte focada rodou 93 testes e todos passaram. Na suíte completa, a referência de 795 casos teve 785 aprovados, seis ignorados e quatro falhas. A execução final teve **803 casos, 793 aprovados, seis ignorados e as mesmas quatro falhas**. Ela ocorreu com `OFFLINE_ONLY=true`, `DEBUG=false` e acesso aos temporários do Windows. Uma tentativa intermediária encontrou `WinError 5` ao substituir um arquivo temporário do teste de publicação. A repetição completa eliminou esse erro sem alteração no código de publicação.

- `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2` observou 0 sentinelas e esperava 9.
- `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline` divergiu das métricas do golden master legado.
- `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts` observou 22 conflitos e esperava 21.
- `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization` observou 0 processos com múltiplas marcações Gold PT e esperava 1.

```powershell
.venv/Scripts/python.exe -m unittest test_pt_execution_structure test_ted_tabular_sections test_document_temporal_normalization test_pt_normalizer test_ted_normalizer -q
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe _tmp_etapa_3_3/replay_identity.py tabular_44_after
.venv/Scripts/python.exe _tmp_etapa_3_3/verify_tabular_44.py
.venv/Scripts/python.exe scripts/validate_artifact_references.py _tmp_etapa_3_3/tabular_44_after_portable _tmp_etapa_3_3/references_tabular_44_after
.venv/Scripts/python.exe scripts/check_secret_hygiene.py
git diff --check
```

Os comandos usaram `PYTHONPATH=backend;.;tests` nos testes focados e `PYTHONPATH=backend;.` na suíte completa. Os replays e o validador também usaram `V2_DUAL_WRITE=true`. A revisão conferiu as coordenadas, o diff de cada arquivo e a integridade da baseline. As mudanças preexistentes do relatório da Etapa 3.3 permaneceram fora do escopo desta etapa. Navegação Selenium, fontes externas, classificadores, completude, consolidação, exportação de formatos e dashboard ficaram fora do diff da Etapa 4.4.

## Pendências

- Etapa 4.5. Validar o conjunto das quatro famílias com a matriz completa de decisão, a leitura dos contratos V2 e legados e a portabilidade. Conferir como os consumidores apresentam quadros ambíguos quando só há resumo textual. Avaliar com o negócio se mês e ano devem satisfazer a completude de PT, conforme registrado na Etapa 4.3.
- Etapa 5. Adjudicar origem e coexistência de valores explícitos e calculados, o uso de campos de instrumentos relacionados e a reconciliação de evidências textuais e tabulares contraditórias entre documentos. Avaliar representação de múltiplas colunas de execução, de partícipes e de composição de equipes somente se houver demanda no contrato. Para quadros com mesclagem e PDFs ou DOCX sem grade preservada, a reconstrução exige evidência estrutural adicional.

Commit sugerido após revisão humana `fix(normalizacao): preservar associacoes e evidencias tabulares`.

## Apêndice de dimensões por captura

Cada item é `linhas × colunas`, na ordem de `snapshot.tables`. Intervalos de largura refletem as larguras mínima e máxima observadas, sem expansão de células. Identidades repetidas correspondem a capturas distintas da mesma entidade. A leitura das células e os diagnósticos por tabela estão no inventário local citado acima.

| Família | Processo | Identidade | Tabelas | Dimensões em ordem |
| --- | --- | --- | ---: | --- |
| ACT | `08650.063489/2021-11` | `document:7366509` | 5 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ACT | `60090.000269/2020-16` | `document:5123692` | 6 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ACT | `60090.000445/2023-54` | `document:7384212` | 6 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ACT | `60090.000572/2024-34` | `document:8661398` | 10 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ACT | `60090.000572/2024-34` | `document:8661398` | 10 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ACT | `60090.000590/2026-88` | `document:10342276` | 6 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ACT | `60093.000125/2020-21` | `document:2966550` | 7 | 1×2 · 1×2 · 1×2 · 1×2 · 23×4–8 · 23×2–4 · 1×2 |
| ACT | `60093.000183/2021-36` | `document:7034184` | 6 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60000.006323/2025-03` | `document:9477212` | 4 | 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000269/2020-16` | `document:4728086` | 3 | 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000445/2023-54` | `document:7179000` | 3 | 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000572/2024-34` | `document:8268524` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000590/2026-88` | `document:10253806` | 3 | 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000615/2022-10` | `document:6175026` | 4 | 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000656/2025-59` | `document:9059665` | 3 | 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000692/2021-99` | `document:4741942` | 3 | 3×3 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.000811/2026-18` | `document:10187618` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.001049/2022-63` | `document:7732269` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.001126/2022-85` | `document:7149474` | 4 | 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.001132/2024-02` | `document:10463195` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.001292/2025-24` | `document:10211347` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.001314/2025-56` | `document:9594337` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60090.001393/2025-03` | `document:9569346` | 5 | 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60092.000208/2017-25` | `document:709923` | 2 | 1×2 · 1×2 |
| ADMINISTRATIVE | `60092.000220/2021-16` | `document:4854874` | 4 | 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60092.000322/2022-12` | `document:8866885` | 4 | 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60093.000125/2020-21` | `document:2781334` | 4 | 1×2 · 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60093.000183/2021-36` | `document:6559594` | 3 | 1×2 · 1×2 · 1×2 |
| ADMINISTRATIVE | `60093.000587/2017-43` | `document:991710` | 2 | 1×2 · 1×2 |
| PT | `08650.063489/2021-11` | `document:7366691` | 17 | 7×1–8 · 7×1–8 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 16×1–6 · 1×2 · 1×2 · 1×2 |
| PT | `60090.000269/2020-16` | `document:5123898` | 21 | 7×1–8 · 7×1–8 · 2×1 · 2×1 · 2×1 · 2×1 · 1×1 · 2×1 · 2×1 · 2×1 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 6×5–6 · 8×1–4 · 1×2 · 1×2 · 1×2 · 1×2 |
| PT | `60090.000445/2023-54` | `document:7384414` | 17 | 8×1–8 · 7×1–8 · 3×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 9×1–9 · 1×2 · 1×2 · 1×2 |
| PT | `60090.000572/2024-34` | `document:8661629` | 23 | 7×1–6 · 7×1–6 · 9×1–6 · 7×1–6 · 7×1–6 · 7×1–6 · 5×2 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 3×2 · 1×1 · 7×1–5 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| PT | `60090.000572/2024-34` | `document:8975747` | 19 | 7×1–6 · 7×1–6 · 7×1–6 · 7×1–6 · 5×2 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 3×2 · 9×3–25 · 8×3 · 11×4–5 · 1×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| PT | `60090.000590/2026-88` | `document:10342499` | 9 | 9×1–6 · 9×1–6 · 5×2 · 6×4 · 6×5 · 7×3 · 1×2 · 1×2 · 1×2 |
| PT | `60090.001126/2022-85` | `document:7253415` | 18 | 7×1–8 · 7×1–8 · 2×1 · 2×1 · 2×1 · 2×1 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 8×4–9 · 1×2 · 1×2 · 1×2 |
| PT | `60090.001314/2025-56` | `document:10228671` | 4 | 31×1–8 · 1×2 · 1×2 · 1×2 |
| PT | `60090.001393/2025-03` | `document:9705966` | 14 | 9×1–6 · 9×1–6 · 5×2 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 6×2 · 1×1 · 9×4–5 · 1×2 · 1×2 · 1×2 |
| PT | `60092.000208/2017-25` | `document:6256890` | 4 | 9×5–7 · 1×2 · 1×2 · 1×2 |
| PT | `60092.000208/2017-25` | `document:820799` | 6 | 11×1–5 · 11×1–5 · 10×4–8 · 1×2 · 1×2 · 1×2 |
| PT | `60092.000220/2021-16` | `document:6220120` | 7 | 4×4 · 17×1–4 · 4×2 · 1×2 · 1×2 · 1×2 · 1×2 |
| PT | `60092.000322/2022-12` | `document:9017637` | 14 | 8×1–6 · 8×1–6 · 5×2 · 1×1 · 1×1 · 1×1 · 1×1 · 1×1 · 3×2 · 1×1 · 10×2–5 · 1×2 · 1×2 · 1×2 |
| PT | `60093.000183/2021-36` | `document:7034370` | 21 | 7×1–8 · 9×1–8 · 2×1 · 2×1 · 2×1 · 2×1 · 1×1 · 1×1 · 1×1 · 2×1 · 2×1 · 1×1 · 1×1 · 1×1 · 1×1 · 8×4–8 · 8×2–4 · 1×2 · 1×2 · 1×2 · 1×2 |
| PT | `60093.000587/2017-43` | `document:1028007` | 6 | 11×1–5 · 11×1–5 · 10×4–8 · 1×2 · 1×2 · 1×2 |
| PT | `60093.000587/2017-43` | `document:6872406` | 4 | 17×1–5 · 1×2 · 1×2 · 1×2 |
| TED | `60090.000165/2024-27` | `document:8080147` | 18 | 1×1 · 4×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1–21 · 3×4–8 · 2×1 · 2×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1 · 1×2 · 1×2 · 1×2 |
| TED | `60090.000567/2022-60` | `document:6254200` | 18 | 1×1 · 4×1 · 2×1 · 5×1 · 2×1 · 2×1 · 6×1–21 · 4×5 · 2×1 · 2×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1 · 1×2 · 1×2 · 1×2 |
| TED | `60090.000777/2021-77` | `document:4962706` | 19 | 1×1 · 4×1 · 2×1 · 5×1 · 2×1 · 8×1–37 · 6×4–7 · 10×1–25 · 8×3 · 2×1 · 2×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1 · 1×2 · 1×2 · 1×2 |
| TED | `60092.000087/2026-11` | `document:10143988` | 4 | 36×1 · 1×2 · 1×2 · 1×2 |
| TED | `60092.000266/2020-54` | `document:3554312` | 19 | 1×1 · 4×1 · 2×1 · 5×1 · 2×1 · 2×1 · 9×1–21 · 2×3 · 5×2–3 · 2×1 · 2×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1 · 1×2 · 1×2 · 1×2 |
| TED | `60092.000353/2023-54` | `document:8090246` | 17 | 1×1 · 4×1 · 2×1 · 5×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1 · 1×2 · 1×2 · 1×2 |
| TED | `60093.000180/2022-83` | `document:6965090` | 18 | 1×1 · 4×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1–7 · 3×2 · 2×1 · 2×1 · 2×1 · 5×1 · 2×1 · 2×1 · 5×1 · 1×2 · 1×2 · 1×2 |
