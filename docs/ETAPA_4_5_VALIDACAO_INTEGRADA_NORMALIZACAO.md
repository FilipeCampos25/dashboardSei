# Etapa 4.5 — Validação integrada da normalização documental

**Status `IMPLEMENTED`, aguardando revisão humana.** Dois replays offline em ordens opostas reproduziram os resultados dos 88 snapshots. A auditoria da Etapa 4.4 confirmou as 28 linhas verificadas de PT, a retirada das oito entradas ambíguas de `6256890`, a preservação dos resumos desse plano e a recuperação do cronograma TED de R$ 9.695.000,00. A única correção funcional desta etapa recupera a proveniência de seções financeiras textuais em envelopes TED do reprocessador individual.

A análise partiu dos relatórios das [Etapas 3.3](ETAPA_3_3_VALIDACAO_INTEGRADA_CANONICA.md), [4.1](ETAPA_4_1_NORMALIZACAO_MONETARIA.md), [4.2](ETAPA_4_2_IDENTIFICACAO_DOCUMENTAL_INSTITUCIONAL.md), [4.3](ETAPA_4_3_NORMALIZACAO_TEMPORAL.md) e [4.4](ETAPA_4_4_INTERPRETACAO_TABULAR.md). O inventário tabular privado da Etapa 4.4 foi cruzado com as células originais de todas as capturas. Seus 52 snapshots com tabelas correspondem a 436 tabelas, incluindo ocorrências de diagramação, aninhamento e capturas repetidas.

## Matriz de integração

| Passagem | Dependência e precedência observadas | Contrato e verificação |
| --- | --- | --- |
| Captura → extração validada | `snapshot_content_issue` usa o conteúdo persistido. A classificação e a avaliação Gold recebem a identidade recuperada e os estados de aquisição. Título e preview têm evidência distinta de texto integral e células. | Bronze mantém texto, ordem das células e metadados. Nos envelopes, 14 capturas de navegação ou carregamento resultaram em `BLOCKED`, com identidade do diagnóstico igual à do registro. |
| Identidade → função → política | `determine_family`, `DocumentIdentity` e classificadores delimitam família, processo, candidato e documento. Número/ano do instrumento e códigos de UG vivem em campos próprios. A função resolvida orienta aplicabilidade e seleção. | Os estados semânticos, identidades, scores, margens e decisões das publicações conferiram entre 4.4 e 4.5. Identidades de documento e anexo permanecem tipadas. |
| Texto/células → dinheiro TED | `_extract_money` valida e compara candidatos rotulados do valor global. `_extract_table_like` interpreta cronograma, plano e metas, com regras próprias. A variante de capital e custeio é fallback quando as leituras anteriores do cronograma ficam vazias. | O CSV preserva o valor decimal e as seções descritivas. O V2 preserva ambas as evidências monetárias em caso de conflito. O total observado em uma seção conserva seu rótulo e origem. |
| Texto/células → instituição | ACT resolve partícipes qualificados e intermediários. TED usa o cabeçalho ou rótulo do papel e guarda nome e código de UG separadamente. PT usa a unidade no cadastro correspondente e preserva conflito entre nomes de autoridade equivalente. No administrativo, o cabeçalho e a função contextual delimitam origem e destino. | Evidências e valores institucionais conferiram com a Etapa 4.4. Testes sintéticos cobrem papéis, candidatos conflitantes, menções sem qualificação e isolamento de dados entre famílias. |
| Texto/células → período | `temporal_date` preserva a granularidade e delimita o contexto de assinatura. `temporal_duration.add_inclusive_duration` usa um marco identificado. ACT admite complemento de publicação por extrato no V2. TED guarda limites explícitos separados de resultados calculados. PT distingue execução e vigência. | Parcial, conflito e marco ausente ficam nos diagnósticos ou evidências. Um campo de dia vazio pode coexistir com mês/ano válido. |
| PT → grade → execução | `_execution_entries_from_tables` usa cabeçalhos e larguras consistentes, inclusive a variante com ordinal sequencial. `_execution_entries_v2` mantém a posição observada e o documento de origem. | `metas_raw` e `acoes_raw` preservam o resumo. Cada célula publicada nas 28 linhas foi comparada com seu valor bruto. |
| Diagnóstico → Silver/Gold/V2 | `FieldResult` e políticas por família interpretam aplicabilidade e estado. Os exportadores aplicam os critérios de completude e o gate documental. A seleção canônica decide em conjunto por processo e família. | Silver retém campos úteis mesmo sem elegibilidade. O lado legado preserva seus critérios históricos. O envelope individual usa o escopo de uma captura e o sidecar de exportação recebe as decisões do conjunto. |
| Adaptador → evidência detalhada | `adapt_legacy_record` parte de valores escalares. O replay enriquece campos por família com os mesmos construtores usados na exportação. A projeção financeira TED agora inclui seções textuais resolvidas. | Dados e evidências foram comparados campo a campo. A única diferença frente à Etapa 4.4 no conteúdo dos envelopes é a proveniência e o diagnóstico das cinco seções listadas abaixo. |
| Exportadores → consumo | CSV e sidecars alimentam a revisão e o consumidor consolidado. A escolha de documento principal e a precedência de cada campo consolidado são operações distintas. | A árvore documental foi validada após promoção e realocação. O consumidor consolidado foi executado somente em uma cópia de auditoria para o inventário da Etapa 5. |

## Auditoria dos campos e invariantes

O inventário local `_tmp_etapa_3_3/inventario_campos_45_privado.json` reúne os 88 registros por processo, família, identidade e caminho da captura, com valores, regras, evidências brutas e suas localizações, diagnósticos e estados de aquisição e validação. A comparação incluiu CSVs, decisões e sidecars, além da conferência dos estados pelo contrato `FieldResult`. O inventário tabular `_tmp_etapa_3_3/inventario_tabular_44_privado.json` contém as células e os casos em que o material está na captura sem uma projeção escalar confiável.

| Família | Capturas | Presente | Ausente | Não avaliado | Indeterminado | Conflito | Esperado em outro documento | Não aplicável |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ACT | 19 | 95 | 15 | 120 | 18 | 8 | 0 | 0 |
| PT | 36 | 137 | 0 | 72 | 36 | 17 | 0 | 0 |
| TED | 10 | 124 | 0 | 64 | 12 | 4 | 6 | 0 |
| Administrativo | 23 | 157 | 0 | 43 | 19 | 6 | 7 | 32 |

As contagens são as dos envelopes, com perfis e projeções de cada família. `PRESENT` implica um valor no contrato. A correção semântica é verificada pela evidência e pela regra. `ABSENT` representa ausência avaliada pelo perfil correspondente. `NOT_EVALUATED` também é usado pelo adaptador de dados históricos quando o registro não comprova estado mais específico. `UNRESOLVED` pode incluir valor parcial, ambiguidade ou interpretação inválida, conforme regra, alerta ou evidência bruta. `CONFLICT` conserva candidatos incompatíveis. Um campo aplicável mas ausente na captura, a equipe administrativa tabular que carece de campo e um mês explicitamente observado sem dia têm diagnósticos distintos. O estado técnico da extração está na aquisição. As tabelas de naturezas TED, as grades incompletas de PT e os anexos de ACT sem projeção detalhada são exemplos de material presente no snapshot que fica disponível para revisão.

### Monetário, documental e institucional

- Os oito valores globais legados conferiram com o replay da Etapa 4.1. Em ordem de processo, `60090.000165/2024-27` manteve R$ 7.982.430,48, `60090.000453/2017-52` R$ 3.587.600,00, `60090.000567/2022-60` R$ 3.240.684,00, `60090.000777/2021-77` R$ 9.695.000,00, `60092.000087/2026-11` R$ 1.432.250,00, `60092.000266/2020-54` R$ 1.255.800,00, `60092.000353/2023-54` R$ 130.000,00 e `60093.000180/2022-83` R$ 2.224.080,00. Os estados e as evidências de valor global dos dez registros TED V2 também conferiram com a Etapa 4.4.
- No TED `4962706`, o total declarado é a última célula do quadro de desembolso T7. A regra `ted.cronograma_desembolso.capital_custeio` conserva os cabeçalhos e a célula vazia. O global `9695000.00` tem evidências próprias no texto e na T6, pela regra `ted.money.section`. O valor do cronograma é a leitura do total declarado. Testes sintéticos cobriram centavos exatos, zero explícito, ausência, fontes global textual/tabular em conflito e quadros de natureza sem valor global.
- No TED `3554312`, a identificação `12/2020` continua no processo `60092.000266/2020-54`. A identificação do instrumento é independente da identidade SEI e do número do processo. As unidades descentralizadora e descentralizada preservam seus campos de nome e UG, respeitando os papéis do cadastro. A comparação de todas as projeções institucionais com a Etapa 4.4 mostrou igualdade. Os testes sintéticos mantiveram a abstenção diante de nomes concorrentes de mesma autoridade e excluíram instituições mencionadas apenas no objeto ou em outra função.

### Temporal e tabular

| Captura | Invariante verificada |
| --- | --- |
| PT `attachment:4747606` | INPE, junho/2025 a junho/2030 como meses e duas assinaturas observadas. Limites de dia vazios, 536 pontos, `retained_silver`. |
| PT `document:6872406` | IFRO, 01/2023 a 01/2028 como meses e duas assinaturas observadas. Limites de dia vazios, 593 pontos, `retained_silver`. |
| PT `document:1028007` e `attachment:4748843` | 2018 a 2023 permanece evidência anual no primeiro. O segundo mantém o EMA e o período de execução 2025-11-05 a 2030-11-05, com 889 pontos e Gold. Os limites de execução e de vigência conservam seus papéis. |
| ACT `5123692`, `10342276` e `8661398` | Duas cláusulas expressas de última assinatura sustentam cálculos inclusivos. Em `8661398`, a pluralidade de datas sob cláusula de assinatura mantém a vigência indeterminada. |
| ACT `7366509` e extrato `attachment:3569586` | Assinatura em 2023-08-31. O V2 guarda vigência calculada de 2023-09-04 a 2026-09-03 a partir da publicação do extrato, com a evidência do documento relacionado. O CSV do instrumento mantém o marco ausente. |
| TED `3554312`, `4962706`, `8090246`, `6254200`, `10143988` | Limites declarados mensais e cálculo em trilhas próprias. O cálculo 2020-12-23 a 2022-12-22 é compatível com os meses declarados do TED `3554312`. As assinaturas distintas de `4962706` e `8090246` conservam a abstenção singular. O TED `10143988` mantém o marco explícito e o fim inclusivo em 2028-02-28. |
| Administrativo `4728086`, `4741942`, `8866885` | Datação do documento preservada onde o cabeçalho a sustenta. Assinaturas, elaboração e datas de atos citados seguem contextos distintos. Em `8866885`, as duas assinaturas permanecem na lista e o campo singular segue vazio. |
| PT `5123898`, `8975747`, `10342499`, `9705966` | Cinco linhas na T16, dez na T14, cinco na T5 e oito na T11, respectivamente. A auditoria verificou valores, colunas, linhas e proveniência de cada célula projetada. Testes complementaram as verificações de células vazias, cabeçalhos repetidos e grades ambíguas. |
| PT `6256890` | Oito entradas ambíguas removidas da T1. `metas_raw` e `acoes_raw` permanecem no Gold, e o replay confirma a abstenção estrutural. |

A regra de completude do PT continua exigindo evidência documental e limites de dia ordenados para publicar o candidato canônico completo. A adoção futura de mês/ano para completude depende de decisão de negócio.

## Defeito confirmado e correção

O filtro financeiro do replay individual aceitava diagnóstico de seção somente quando havia índice de tabela. Assim, o adaptador genérico conservava o valor de uma seção textual, mas descartava trecho de origem, documento e regra que o normalizador já havia produzido. O exportador documental TED já preservava essa evidência. O teste sintético reproduziu ambos os campos como `PRESENT` com lista de evidências vazia.

Em `backend/app/services/offline_reprocessor.py`, a projeção usa o diagnóstico financeiro quando há valor resolvido, inclusive `snapshot.text`. O construtor TED existente guarda trecho, regra e identidade e conserva coordenadas quando observáveis. `tests/test_offline_reprocessor.py` passou a verificar as duas seções de texto e a independência do valor global. A correção mantém os estados e valores, inclusive o comportamento das seções vazias. Os cinco diagnósticos acrescentam caminhos no envelope individual.

| Processo e captura | Campo enriquecido | Evidência |
| --- | --- | --- |
| `60090.000453/2017-52`, `attachment:364767` | `cronograma_desembolso` | Seção textual do formulário, incluindo a evidência do total de desembolso, com regra, documento e caminho no diagnóstico. |
| `60090.000840/2025-07`, `attachment:4663375` | `plano_aplicacao` e `cronograma_desembolso` | Seções textuais distintas do plano, ambas com seus trechos e regras. A natureza de plano relacionado permanece. |
| `60090.001286/2024-96`, `attachment:4638138` | `plano_aplicacao` e `cronograma_desembolso` | Seções textuais distintas do plano, ambas com seus trechos e regras. A natureza de plano relacionado permanece. |

## Contratos, determinismo e integridade

| Publicação | Etapa 4.3 | Etapa 4.4 | Etapa 4.5 |
| --- | ---: | ---: | ---: |
| PT Gold | 2 | 2 | 2 |
| ACT Gold | 7 | 7 | 7 |
| TED Gold legado | 8 | 8 | 8 |
| Vencedor TED V2 | 7 | 7 | 7 |
| Administrativo publicado | 22 | 22 | 22 |

O oitavo TED legado é o formulário de 2017. Seu valor correto permanece disponível e sua elegibilidade V2 continua insuficiente para um vencedor. A política documental também preserva os planos TED de 2024 e 2025 em Silver. Nos ACTs, a publicação do instrumento e o complemento V2 por extrato têm proveniência distinta. Os CSVs legados mantiveram cabeçalhos, identidades, valores e decisões. Os sidecars publicados e os diagnósticos correspondentes conferiram integralmente com a Etapa 4.4.

Cada replay processou 88 snapshots e quatro JSONs auxiliares sem família, com zero erros. A segunda ordem inverteu a visita aos snapshots no reprocessador, a enumeração ACT e PT, e a lista de entradas dos exportadores TED e administrativo. Compararam-se as listas de registros como coleções, preservando a ordem de células, estruturas de execução e evidências dentro de cada registro. Os 131 artefatos da árvore e os 88 envelopes foram equivalentes em ordem oposta. A comparação da publicação com a 4.4 desconsiderou apenas ID e timestamps da execução no manifesto. Os 121 arquivos protegidos conferiram antes e depois com o manifesto histórico por SHA-256. Digest consolidado histórico conferido via os hashes individuais `f6f14994f6160aa6ebfa7a139bf2fcc4ae9dd9a2d8427ce7fe41fde1abb9a3be`.

O primeiro passe do validador encontrou a limitação conhecida da comparação de bytes quando a própria conversão reescreve CSVs usados como destino. A normalização de caminhos em uma cópia isolada atualizou 11 arquivos. A execução sobre essa árvore portável exerceu a promoção, a realocação e a reexportação das quatro famílias. A contagem de referências antigas que não abrem a partir do diretório corrente é uma característica do contador histórico para caminhos relativos. A resolução contra a raiz portátil e a validação após realocação tiveram zero quebras. A execução na árvore já publicada encontrou 94 JSONs documentais, entre eles seis aliases publicados de ACT, e oito auxiliares. Os dois replays diretos usaram os 88 snapshots da coleta congelada.

| Referências em 26 arquivos publicados | 4.3 | 4.4 | 4.5 |
| --- | ---: | ---: | ---: |
| Ocorrências | 1.555 | 1.528 | 1.528 |
| Destinos distintos | 98 | 98 | 98 |
| Caminhos inválidos ou quebrados após realocação | 0 | 0 | 0 |
| Diferenças de hash no destino ou de decisão canônica após realocação | 0 | 0 | 0 |

Na Etapa 4.5, a comparação posicional confirmou os mesmos destinos em todos os caminhos da Etapa 4.4. A verificação cruzou 1.524 ocorrências com o processo do registro e conferiu as quatro referências de sidecar para CSV por caminho e hash. Encontrou zero associações incorretas nas verificações de processo e na validação das células e das evidências individuais. Os caminhos de evidência dos 88 envelopes apontam para a própria captura. Os envelopes somaram 1.330 referências, ante 1.325 na Etapa 4.4, com as cinco adições descritas na correção. As contagens de envelopes e de publicação pertencem a conjuntos diferentes.

### Ocorrências da Etapa 4.3 para a 4.4

A comparação usou arquivo, posição da referência no JSON ou CSV e destino relativo resolvido. As remoções e adições foram encontradas em posições distintas. Nenhuma referência persistente mudou de destino. O saldo de −27 corresponde a 31 remoções e quatro adições.

| Origem | Ocorrências | Posições e justificativa |
| --- | ---: | --- |
| `v2/pt_normalizado.v2.json`, registro 1, `execution_entries` de `6256890`, índices 0 e 2–7 | −28 | Cada entrada continha quatro `evidence.location.source_path`, em `meta`, `acao`, `responsavel` e `periodo`. São sete linhas da T1 com grade ambígua. |
| Mesmo registro e tabela, entrada 1 | −3 | Caminhos em `meta`, `acao` e `responsavel`. A entrada carecia de caminho para `periodo`. |
| `v2/ted_normalizado.v2.json`, registro 6, `4962706` | +2 | `plano_aplicacao` na T9 e `cronograma_desembolso` na T7. |
| Mesmo sidecar, registro 7, `3554312` | +2 | `plano_aplicacao` na T8 e `cronograma_desembolso` na T9. |

Os índices JSON acima começam em zero. Os números de tabela TED começam em um. Os 98 mesmos destinos continuam acessíveis. No PT, a remoção de vínculos sem grade confirmada coexiste com o snapshot e os resumos. No TED, as quatro adições ligam as evidências ao snapshot onde estão as tabelas.

## Testes e revisão

- Suíte focada de reprocessamento, normalizadores, políticas, portabilidade e seleção. **184 aprovados.** Abrange contabilidade monetária e tabular, papéis institucionais, assinaturas e precisão, completude Silver, isolamento de processo e família, canonização, identidade e contrato portável.
- Antes da correção, a suíte completa repetiu **803 executados, 793 aprovados, seis ignorados e quatro falhas**. Depois, **804 executados, 794 aprovados, seis ignorados, quatro falhas e zero erros**. O caso adicional é a regressão de proveniência financeira textual. A primeira execução restrita teve erros de ACL nos temporários do Windows. A suíte com acesso aos temporários eliminou os erros ambientais.
- `git diff --check` e `scripts/check_secret_hygiene.py` passaram. A revisão conferiu o diff incrementado desta etapa, o escopo dos arquivos preexistentes, os arquivos protegidos e a exclusão dos inventários privados. A execução foi offline e usou somente capturas e fixtures locais.

Falhas históricas reproduzidas nominalmente.

- `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`. Zero sentinelas observadas e nove esperadas.
- `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline`. Divergência das métricas de caracterização do golden master legado.
- `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts`. 22 conflitos observados e 21 esperados.
- `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization`. Zero processos com múltiplas marcações Gold PT e um esperado.

Comandos com `OFFLINE_ONLY=true`, `DEBUG=false` e `PYTHONPATH=backend;.`. A suíte focada também incluiu `tests` no caminho de importação, e os replays documentais usaram `V2_DUAL_WRITE=true`.

```powershell
.venv/Scripts/python.exe -m unittest test_offline_reprocessor test_document_temporal_normalization test_ted_tabular_sections test_pt_execution_structure test_ted_normalizer test_act_normalizer test_act_field_consolidation test_ted_field_consolidation test_portable_paths test_administrativo_context_fields test_ted_canonical_selection test_pt_provenance -q
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe _tmp_etapa_3_3/run_integrated_45.py integrated_45_final
.venv/Scripts/python.exe scripts/validate_artifact_references.py _tmp_etapa_3_3/integrated_45_final_portable _tmp_etapa_3_3/references_integrated_45_final
.venv/Scripts/python.exe scripts/check_secret_hygiene.py
git diff --check
```

Os arquivos privados `audit_integrated_45.py` e `audit_consolidation_45.py` usaram `PYTHONPATH=backend;scripts` para cruzar árvores, inventários e exportadores. A equalização inicial de caminhos usa `prepare_artifact_tree`. A captura disponível limita a confirmação de grades HTML mescladas, OCR e coordenadas de PDFs ou DOCX linearizados. A investigação offline verifica o que foi capturado, aplicado e publicado por estes contratos. Informações externas à captura, equivalência institucional e autoridade entre documentos dependem de evidência adicional.

## Histórico Git e estratégia

A branch é `refactor/normalizacao-pipeline-v2` e o HEAD é `7bbc7b5a5d29af868869d710d4d871e9e76d4dbf`, da Etapa 4.2. O índice está vazio. As etapas 4.3 e 4.4 permanecem no diretório de trabalho. A alteração preexistente em `docs/ETAPA_3_3_VALIDACAO_INTEGRADA_CANONICA.md` registra a aprovação da Etapa 3.3 e fica fora dos commits propostos.

| Atribuição | Arquivos e evidência |
| --- | --- |
| 4.3, temporal | `temporal_date.py`, `temporal_duration.py`, `act_normalizer.py`, `documento_administrativo_normalizer.py`, `test_document_temporal_normalization.py`, mudanças temporais em `test_act_handler.py`, `test_act_normalizer.py`, `test_administrativo_context_fields.py`, `test_administrativo_dates.py`, `test_administrativo_provenance.py`, `test_normalization_contract.py`, `test_pt_normalizer.py`, `test_pt_provenance.py` e `test_ted_normalizer.py`, e relatório 4.3. |
| 4.4, tabular | `test_pt_execution_structure.py`, `test_ted_tabular_sections.py` e relatório 4.4. Os hunks tabulares do PT são recuperáveis contra a cópia local `pt_before_tabular.py`. |
| 4.3 e 4.4 | `pt_normalizer.py`, `ted_normalizer.py` e `offline_reprocessor.py`. No PT há lógica temporal e grade de execução. No TED, a integração usa a leitura de tabelas e evidências tanto em vigência quanto em seções financeiras. No reprocessador, as projeções temporais e tabulares compartilham a mesma filtragem de diagnósticos TED e construção do registro PT. |
| 4.5 | Um ajuste na condição de projeção financeira de `offline_reprocessor.py`, a nova regressão em `tests/test_offline_reprocessor.py` e este relatório. O primeiro arquivo contém mudanças das três etapas. |

Os outputs históricos e a cópia intermediária do PT sustentam a atribuição funcional. A evidência Git disponível carece de um patch intermediário autenticável que separe integralmente o TED e o reprocessador entre a 4.3 e a 4.4. Após nova autorização, sugere-se um commit conjunto explícito `fix(normalizacao): integrar datas e evidencias tabulares das etapas 4.3 e 4.4`, seguido de `fix(reprocessamento): preservar evidencias financeiras textuais no replay TED` para a Etapa 4.5 e seu relatório. A condição de projeção anterior à 4.5 é recuperável pelo diff desta etapa e pelo replay de referência. O staging futuro deve conferir esse ponto e excluir a documentação preexistente da 3.3 e os inventários privados. O HEAD e o índice foram apenas inspecionados nesta execução.

## Inventário para a Etapa 5

O inventário privado `_tmp_etapa_3_3/inventario_consolidacao_45_privado.json` registra os 33 processos do dashboard congelado, os 31 reproduzidos numa cópia privada e 248 entradas de resolução e projeção. Cada entrada inclui processo, campo, valores congelado e reproduzido, fonte declarada, linha/snapshot efetivo quando rastreável, evidências concorrentes, impacto, dependências e investigação proposta. As duas linhas presentes apenas no congelado, `60090.000840/2025-07` e `60090.001286/2024-96`, correspondem a planos TED fora do conjunto Gold da reexportação. Essa diferença pertence à comparação do produtor do dashboard com o artefato congelado. A publicação documental da Etapa 4.5 foi comparada à 4.4 e preservou a mesma política.

O produtor usa ACT Gold antes de preview para número, ACT Gold antes de PT e preview para parceiro e objeto, e ACT antes de PT e preview para a resolução de vigência. O cálculo da prioridade usa a tupla inteira de vigência. Para assinaturas, a ordem é ACT Gold, PT e memorando publicado, com fallback à maior data da lista. As projeções de TED vêm da linha Gold legada, com fallback ao payload conforme disponibilidade. A classificação do documento principal usa TED, ACT, PT e parceria em sequência. Ela pode apontar para outra fonte que a resolução de um campo. O rótulo de qualidade também considera a decisão documental e conflitos. As regras permanecem as existentes no código do consumidor.

| Campo | ACT Gold | PT Gold | PT Silver | Memorando | Preview | Sem valor |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Número de acordo | 7 | 0 | 0 | 0 | 5 | 19 |
| Parceiro | 7 | 2 | 5 | 0 | 6 | 11 |
| Objeto | 7 | 2 | 6 | 0 | 5 | 11 |
| Vigência | 2 | 1 | 1 | 0 | 16 | 11 |
| Assinatura | 7 | 1 | 7 | 1 | 0 | 15 |

| Processo e pendência | Valor congelado ou reproduzido, fonte declarada e fonte efetiva | Evidências concorrentes, impacto e investigação |
| --- | --- | --- |
| `60090.000269/2020-16` e `60090.000590/2026-88`, vigência | Congelado indica `act_gold` no rótulo bruto, com ACT Gold falso. No replay, os limites 2021-12-20 a 2026-12-19 e 2026-08-31 a 2031-08-30 provêm dos ACTs `5123692` e `10342276`. | A contradição de metadados histórica é confirmada. Os limites do replay conferem com cálculo da última assinatura expressa no V2. Revisar a proveniência por limite e distinguir cálculo de texto documental. |
| `60090.000615/2022-10`, `60090.001292/2025-24` e `60090.000702/2025-10`, vigência | Congelado indica `act_gold` com ACT Gold falso e rótulos 2022-06-24 a 2027-06-23, 2025-11-05 a 2030-11-04 e 2026-01-05 a 2031-01-04. O rótulo congelado sozinho é insuficiente para provar a captura efetiva. | No replay os ACTs selecionados estão em Silver e sem limites. Há máximo de duração e assinaturas distintas em `2852106`, fecho de cidade sem assinatura comprovada em `4748821` e PT do INPE com meses em `4747606`. Comparar trilhas de cálculo, estado da captura, execução e publicação. |
| `60093.000183/2021-36` e `60090.000572/2024-34`, vigência e assinatura | Congelado atribui 2023-05-05 a 2028-05-04 e 2024-12-18 a 2029-12-17 a `act_gold`. No replay, a vigência consolidada vem do preview, enquanto o consumidor ainda usa 2023-05-05 e 2024-12-18 como assinaturas singulares pela maior data de uma lista dos ACTs. | Limites conflitantes com a abstenção do documento normalizado. A seleção da maior assinatura foi observada em 12 processos, inclusive PT Gold, PT Silver e memorando. Investigar precedência e evidenciar todo marco antes de apresentá-lo como singular. |
| `08650.063489/2021-11`, vigência por documento relacionado | O consolidado reproduzido adota 2023-08-01 a 2026-07-31 do PT Silver. O ACT é o principal, e seu V2 guarda 2023-09-04 a 2026-09-03 calculados da publicação no extrato `3569586`. | Divergência confirmada entre fonte efetiva e documento principal. Comparar execução do PT, cláusula do ACT e publicação do extrato, com identidade de cada documento e versão do contrato. |
| `60090.001292/2025-24`, execução e vigência | Parceiro `pt_gold` do anexo do EMA. Vigência consolidada de preview com rótulo de 60 meses. O PT documenta execução de 2025-11-05 a 2030-11-05. | Execução com início e fim explícitos e vigência de preview são fatos distintos. Revisar a apresentação e mapear o papel dos limites antes da escolha entre fontes. |
| `60093.000587/2017-43` e `60090.000702/2025-10`, parceiro e períodos | Os parceiros IFRO e INPE vêm de PT Silver no replay. As vigências exibidas vêm de preview. O consumidor escolheu o PT `1028007` no processo IFRO e `4747606` no processo INPE. | `1028007` informa anos, `6872406` traz meses e `4747606` traz meses. Avaliar concorrência e granularidade sem converter a qualidade documental do plano em qualidade de todos os campos consolidados. |
| `60090.000453/2017-52`, documento principal e valor global | O dashboard reproduzido escolhe TED pelo contrato legado, com R$ 3.587.600,00 do formulário. O V2 documental continua sem vencedor. | Divergência confirmada de política. Rastrear a publicação legada, a evidência monetária e a designação de principal separadamente. |
| 31 processos reproduzidos, conflitos de consolidação | O resolvedor reportou 15 conflitos de objeto, 12 de parceiro, seis de assinatura e quatro de vigência. As fontes e valores concorrentes, inclusive preview, estão registrados por processo no inventário privado. | Comparar identidade e papel dos documentos, força da evidência e procedência de cada campo. A qualidade consolidada pode coexistir com um documento Gold e com campos cujo valor efetivo veio de Silver ou de preview. |

Há seis linhas congeladas com fonte de vigência `act_gold` e indicador ACT Gold falso. Uma fixture sintética reproduziu o mecanismo atual quando uma linha ACT Silver chega com limites. Em `_best_vigencia`, o texto derivado de `_period_label(act_row)` recebe `act_gold` com os limites estruturados vazios. A escolha que produziu cada linha congelada depende do conjunto de entradas da execução original.

Para dividir a Etapa 5, o inventário sustenta três frentes de investigação. A primeira é a origem por campo e identidade efetiva em preview, Silver, Gold e documentos relacionados. A segunda é a substituição indevida de ambiguidade, diferença de granularidade ou ausência de marco por datas aparentemente singulares. A terceira é a precedência e o efeito dos conflitos na qualidade do registro consolidado e na designação de documento principal. A Etapa 4.5 encerra com o diagnóstico dessas dependências e aguarda revisão humana.
