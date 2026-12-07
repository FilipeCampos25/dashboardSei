# Etapa 3.2 — Classificação e seleção canônica de TEDs

**Status VALIDATED.** A revisão humana aprovou a Etapa 3.2 para prosseguimento em 07/12/2026. A Etapa 3.1 foi aprovada e conferida no commit independente `f7ef1b3de27def65cb026ac038961685f49eded0`. Este relatório compara o código anterior e o revisado sobre cópias da coleta de 01/12/2026.

## Diagnóstico

| Indicador | Antes | Depois |
| --- | ---: | ---: |
| TEDs no CSV Gold legado | 10 | 8 |
| Vencedores canônicos TED V2 | 0 | 7 |
| Linhas TED V2 com documento associado | 11 | 10 |
| PTs Gold | 2 | 2 |
| ACTs Gold | 7 | 7 |
| Administrativos publicados | 22 | 22 |

- **Classificação V2.** `ted_classifier.py` procurava palavras no texto e nas tabelas inteiras. A presença de `extrato` prevalecia sobre o cabeçalho e a estrutura TED, mesmo em cláusula de publicação. Oito capturas receberam `ted.extract`. O gate documental excluiu as oito por função. Os dois planos já recebiam `ted.work_plan` e também eram excluídos. Por isso nenhum dos dez snapshots chegou ao cálculo de score anterior. A Etapa 1.3 já havia habilitado a disputa por chaves internas e de anexo.
- **Publicação legada.** O classificador compartilhado encontrou `Termo de Execução Descentralizada` no rótulo e na abertura dos dois planos. A regra `cabecalho_ted` precedia `cabecalho_plano_trabalho`, gerando `valid_for_requested_type` e `published_gold`. O exportador aceitava a classificação registrada. A política V2 de campos permite que um plano complemente um instrumento nas seções autorizadas. A publicação do plano como instrumento decorreu da precedência do classificador legado.
- **Inventário e identidade.** O inventário TED disponível é o CSV de status, com 14 linhas, 11 caminhos preenchidos, dez snapshots distintos e três buscas registradas como `not_found`. As aberturas listadas nos dez snapshots usam `highest_tree_match_score`. Em `60090.000453/2017-52`, a linha Silver da ata (`document:692804`, protocolo 0558673, captura registrada como `stub`) aponta para o mesmo caminho que o anexo `attachment:364767`, documento `935996`, protocolo 0763421. O JSON disponível contém o anexo. O exportador produzia duas linhas V2 identificadas como o anexo. No primeiro replay com classificação revisada, o seletor rejeitou as duas linhas pela regra de identidade duplicada. A identidade e o status originais da ata continuam no CSV de captura. Seu conteúdo original está indisponível nesse caminho.
- **Completude e seleção.** O gate documental exige aquisição verificável e função instrumental. Depois dele, a seleção exige identidade tipada e aplica o score de qualidade por processo. O seletor comum usa piso **2**, margem mínima **1** e abstenção em empate. A grade instrumental converte 8/8 campos obrigatórios presentes em `high` (3 pontos), de 1/8 a 7/8 em `medium` (2 pontos) e 0/8 em `low` (1 ponto). Os oito campos são número, ano, objeto, as duas unidades, valor e as duas datas de vigência. Nenhum processo teve segundo concorrente elegível no replay final. A margem observada ficou sem valor para todos. A distância ao piso foi 1 ponto para seis vencedores e zero para o TED de 2020.

## Avaliação individual

Os dez snapshots registraram `FOUND`, `OPENED`, `ACCESSIBLE` e `EXTRACTED`. Os dez tinham validação legada `valid_for_requested_type`, classe `ted` e publicação `published_gold` no status congelado. A tabela apresenta o título da árvore e a validação semântica V2 antes e depois. `Extrato` é `RELATED / ted.extract`, `Plano` é `RELATED / ted.work_plan`, `TED` é `CONFIRMED / ted.instrument` e `Ambíguo` é `AMBIGUOUS` sem função resolvida. `F` representa `document_gold.ineligible.function` seguido de `canonical.unresolved.no_candidate`. `S` representa `document_gold.eligible.verifiable_content` seguido de `canonical.selected`. O score aparece somente para candidatos elegíveis.

| Processo | Identidade e título da árvore | Evidência documental | V2 antes → depois | CSV legado antes → depois |
| --- | --- | --- | --- | --- |
| `60090.000165/2024-27` | `document:8080147` · Termo de Execução Descentralizada nº 05/2024 (7098618) | Cabeçalho numerado, objeto, obrigações, processo no texto e quatro marcas de assinatura eletrônica. O extrato aparece na regra de publicação. | Extrato, inelegível, F → TED, elegível, 8/8 = 3, S | Gold → Gold |
| `60090.000453/2017-52` | `attachment:364767` (documento 935996) · Outros Termo de Execução Descentralizada (0763421) | Formulário de TED com cabeçalho sem número verificável, obrigações, vigência e campos de assinatura no fechamento. O PDF textual tem trechos degradados e campos de assinatura sem prova textual de execução. O vínculo ao processo vem da captura, sem NUP correspondente no texto. A abertura e a estrutura verificável são insuficientes para confirmar TED definitivo. O extrato é citado no corpo. | Extrato, inelegível, F → Ambíguo, inelegível, F, `ted.content.insufficient_instrument_structure` | Gold → Gold pela validação legada explícita |
| `60090.000567/2022-60` | `document:6254200` · Termo (TERMO DE EXECUÇÃO DESCENTRALIZADA Nº 01/2022) (5445344) | Cabeçalho numerado, seções de objeto e obrigações, processo no texto e quatro marcas de assinatura eletrônica. Plano, extrato e aditivo aparecem nas obrigações e nas cláusulas de publicação e alteração. | Extrato, inelegível, F → TED, elegível, 8/8 = 3, S | Gold → Gold |
| `60090.000777/2021-77` | `document:4962706` · Termo de Execução Descentralizada 01/2021 (4288262) | Cabeçalho numerado, obrigações, processo no texto, quatro marcas de assinatura eletrônica e cláusula de publicação com extrato. O diagnóstico aponta divergência entre vigência expressa e calculada. | Extrato, inelegível, F → TED, elegível, 8/8 = 3, S | Gold → Gold |
| `60090.000840/2025-07` | `attachment:4663375` · Plano de Trabalho do Termo de Execução Descentralizada n. 04/2025 (8313465) | Cabeçalho declara plano. Estrutura de metas, desembolso, aplicação e aprovação do plano, com quatro marcas de assinatura eletrônica. O número é referência ao TED. A vinculação ao processo vem da captura. | Plano, inelegível, F → Plano, inelegível, F | Gold → Silver no V2 e fora do CSV Gold |
| `60090.001286/2024-96` | `attachment:4638138` · Plano de Trabalho do Termo de Execução Descentralizada (8272801) | Cabeçalho e estrutura de plano com metas, desembolso, aplicação e aprovação, com quatro marcas de assinatura eletrônica. A menção ao TED identifica o instrumento relacionado. A vinculação ao processo vem da captura. | Plano, inelegível, F → Plano, inelegível, F | Gold → Silver no V2 e fora do CSV Gold |
| `60092.000087/2026-11` | `document:10143988` · TED - Termo de Execução Descentralizada 2 (8985512) | Cabeçalho do documento declara 1/2026. Há objeto, obrigações, processo no texto e quatro marcas de assinatura eletrônica. O extrato consta na regra de publicação. O rótulo da árvore diverge do número do conteúdo. | Extrato, inelegível, F → TED, elegível, 8/8 = 3, S | Gold → Gold |
| `60092.000266/2020-54` | `document:3554312` · Termo de Execução Descentralizada 12/censipam/2020 - de Cumprimento (3043804) | Cabeçalho com identificação composta, objeto, obrigações, processo no texto e quatro marcas de assinatura eletrônica. As cláusulas citam extrato, ofício e aditivo. Número e ano ficam ausentes na normalização. | Extrato, inelegível, F → TED, elegível, 6/8 = 2, S | Gold → Gold |
| `60092.000353/2023-54` | `document:8090246` · TED - Termo de Execução Descentralizada nº 01/2024 (7107842) | Cabeçalho próprio e numerado, seções de objeto e obrigações, processo no texto e quatro marcas de assinatura eletrônica. O extrato aparece na cláusula de publicação. | Extrato, inelegível, F → TED, elegível, 8/8 = 3, S | Gold → Gold |
| `60093.000180/2022-83` | `document:6965090` · Termo de Execução Descentralizada nº 01/2023 (6087861) | Cabeçalho numerado, objeto, obrigações, processo no texto e quatro marcas de assinatura eletrônica. O extrato aparece na regra de publicação. | Extrato, inelegível, F → TED, elegível, 8/8 = 3, S | Gold → Gold |

Os planos têm três campos obrigatórios próprios preenchidos (aplicação, desembolso e metas). A qualidade do plano não pontua na disputa entre instrumentos. Os extratos anteriores tinham qualidade V2 `not_evaluated` pela função atribuída. O formulário de 2017 ficou com qualidade V2 `not_evaluated` quando sua função ficou ambígua. Os sete vencedores V2 são os sete documentos internos identificados como TED na tabela.

## Alterações e comparação

- `ted_classifier.py` passou a reconhecer a função pelo cabeçalho inicial do documento e pela estrutura contratual. Distingue plano, extrato, ata, aditivo, minuta e administrativo. Menções no preâmbulo ou nas cláusulas deixam de substituir o cabeçalho. Um título da árvore pode levantar conflito e provocar abstenção quando declara outra função. O título isolado preserva apenas a candidatura.
- `ted_normalizer.py` aplica essa decisão no exportador após a captura. Uma função documental relacionada ou um conflito explícito impede inclusão no CSV Gold legado, com evidências nos diagnósticos e, quando habilitado, no sidecar V2. O CSV de execução continua registrando a decisão de captura. A compatibilidade legada conserva o formulário de 2017 com sua aprovação histórica. O V2 exige evidência estrutural suficiente e mantém a abstenção desse formulário.
- O exportador confere a identidade tipada do status contra a identidade do snapshot quando ambas estão disponíveis. O caminho reaproveitado da ata permanece registrado no status e deixa de gerar um candidato a partir do corpo do anexo. As regras de duplicidade para candidatos reais, limiar, margem, empate, completude e consolidação permanecem em vigor.
- A primeira comparação em cópia isolada manteve dez linhas no CSV legado e demonstrou sete V2 recuperáveis. O experimento também demonstrou por que aceitar o formulário histórico por palavras dispersas seria permissivo demais. Seu único campo obrigatório extraído é o valor legado de R$ 1,00, que sozinho receberia `medium` se a função fosse confirmada. A versão final exige estrutura verificável e remove do CSV legado apenas os dois falsos positivos desta rodada, ambos planos. Os sete instrumentos com evidência suficiente corrigem falsos negativos do V2.

## Validação offline

| Suíte | Executados | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Etapa 3.1 | 760 | 750 | 6 | 4 | 0 |
| Etapa 3.2 | 765 | 755 | 6 | 4 | 0 |
| Foco e regressão proporcional | 121 | 121 | 0 | 0 | 0 |

As quatro falhas coincidiram nominalmente com a referência.

1. `test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`
2. `test_legacy_metrics_match_explicit_golden_master_offline`
3. `test_approved_precedence_adjudicates_all_21_baseline_conflicts`
4. `test_real_round_shared_counts_match_characterization`

Os testes sintéticos cobrem instrumento com chave verificável, referências a plano, plano, aditivo, extrato, minuta, administrativo, evidência contraditória, ausência de estrutura, campos incompletos abaixo do limiar e permissão de publicação com qualidade suficiente. A regressão cobre empate, piso, margem, tipos de identidade, reutilização de caminho, referências, consolidação e bloqueios de extração da Etapa 2. Os comandos de teste usaram acesso normal aos temporários do Windows após erros de ACL na tentativa restrita.

```powershell
$env:OFFLINE_ONLY = 'true'
$env:DEBUG = 'false'
$env:PYTHONPATH = 'backend;.'
.venv/Scripts/python.exe -m unittest tests.test_ted_taxonomy tests.test_ted_normalizer tests.test_ted_canonical_selection tests.test_ted_provenance tests.test_ted_field_policy tests.test_ted_field_consolidation tests.test_canonical_selection tests.test_act_canonical_selection tests.test_document_extraction_integrity tests.test_artifact_references -q
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe _tmp_ted_32/replay.py reviewed
$env:V2_DUAL_WRITE = 'true'
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_ted_32/references_reviewed
git diff --check
```

- O lote reprocessou **88 snapshots** (36 PT, 19 ACT, dez TED e 23 administrativos), com zero falhas. Quatro JSONs auxiliares ficaram sem família. Os artefatos de PT, ACT e administrativos gerados nos dois replays coincidiram após normalizar caminhos.
- O validador verificou **655 referências**, com zero quebras nas cópias realocadas e zero divergências de hash de destino. A referência reaproveitada da ata resolve para um arquivo existente, com identidade diferente. Essa divergência é tratada pelo exportador TED. Os dez documentos TED disponíveis conservaram as chaves e os caminhos de origem.
- Os **121 arquivos da baseline original** conservaram o SHA-256 da Etapa 3.1. Os snapshots TED e os snapshots sob `candidates/` conservaram seus hashes nas cópias após a exportação. O diff abrange o classificador TED, seu exportador, três arquivos de testes e fixtures e este relatório. A atualização de status da Etapa 3.1 consta em seu relatório próprio. Os testes usaram a coleta congelada e fixtures sintéticas, em modo offline.
- `git diff --check`, a compilação dos módulos modificados e os sete testes de higiene de segredos passaram. A revisão comparou os dez registros TED de origem por chave tipada e confirmou a igualdade dos diagnósticos de campo e dos estados de aquisição após normalizar os caminhos.

## Etapa 4 e limites

- `60090.000453/2017-52` precisa de revisão do valor de R$ 1,00 e da extração do formulário em PDF. Número, ano, objeto, ambas as unidades e datas de vigência estão ausentes nos campos normalizados. A evidência para validar a execução e o teor da ata original é limitada ao material local descrito acima.
- `60092.000266/2020-54` precisa recuperar número e ano a partir do identificador composto. A qualidade `medium` atingiu o piso V2 existente. Esse TED e `60090.000777/2021-77` têm divergências entre as datas explícitas e as calculadas. A revisão de vigências pertence à Etapa 4.
- `60092.000087/2026-11` tem diferença entre a numeração do rótulo da árvore e a do documento, que o normalizador registra como 1/2026. A revisão de autoridade para número e ano fica na Etapa 4. Nos dois planos, as lacunas de campos do instrumento refletem também a função documental distinta.
- A análise de assinatura se limita aos marcadores e blocos presentes nas capturas. A validade formal e a existência de TED definitivo nos processos que forneceram apenas o plano exigem evidência adicional. O material comparativo permanece em `_tmp_ted_32/`, ignorado pelo Git.

Commit independente `fix(ted): distinguir instrumentos de documentos relacionados na selecao canonica`. O hash consta no relatório da Etapa 3.3.
