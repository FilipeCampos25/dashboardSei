# Etapa 4.1 — Extração e validação de valores monetários

**Status VALIDATED.** A revisão humana aprovou a etapa em 08/12/2026 com base nas evidências abaixo. A referência é a coleta congelada de 01/12/2026 e o inventário consolidado da [Etapa 3.3](ETAPA_3_3_VALIDACAO_INTEGRADA_CANONICA.md).

## Diagnóstico

O TED de `60090.000453/2017-52`, `attachment:364767` e documento `935996`, publicou `1.00` no CSV legado. O snapshot `termo_execucao_descentralizada_60090.000453_2017-52.json` contém texto de PDF e zero tabelas estruturadas. As expressões preferenciais não identificaram o global nesse layout. O fallback `ted.money.brl` procurou o primeiro número precedido por `R$` em todo o texto e entrou no cabeçalho do cronograma, que usa `EM R$ 1,00` como unidade de apresentação.

A previsão orçamentária contém `3.587.600,00` nas linhas 142–163 da captura, junto dos rótulos de valor e total. O cronograma tem nove linhas de parcela, uma linha de total e a coluna de valores linearizada. O total declarado em sua última posição é `3.587.600,00`, com correspondência entre o rótulo nas linhas 189–190 e o valor na linha 200. Há parcelas com separadores degradados. A correção usa os dois totais documentados e a associação entre rótulo e posição no formulário. O teste sintético com outro montante reproduziu `1.00` antes da correção.

O fallback também aceitava uma moeda sem relação demonstrada com o global, podia interpretar um número parcialmente quando havia separadores malformados e não preservava divergências entre texto e tabela. O inventário confirmou que essas fragilidades não produziram outro valor global incorreto na rodada.

## Produtores, contratos e consumidores

| Camada ou consumidor | Contrato e achado |
| --- | --- |
| Bronze | `snapshot.text` e `snapshot.tables` fornecem a evidência capturada. A rodada contém sete TEDs HTML e três PDFs textuais. Os índices tabulares deste relatório são os mesmos do diagnóstico, a partir de 1. Linhas de texto são contadas a partir de 1 no snapshot bruto. |
| TED Silver e Gold legado | `build_normalized_record` do normalizador TED interpreta `valor_global` e mantém `plano_aplicacao` e `cronograma_desembolso` como seções textuais. `export_normalized_csv` projeta a linha Gold em `ted_normalizado_latest.csv` e o campo e sua origem em `ted_field_diagnostics_latest.csv`. O legado conserva texto decimal com ponto e duas casas, inclusive `0.00`, ou a string vazia quando inconclusivo. |
| TED V2 e replay individual | `build_ted_v2_record` e o reprocessador offline usam a mesma projeção monetária. O campo resolvido contém o valor e evidências vinculadas à identidade, ao caminho portátil e à célula quando observável. O diagnóstico registra regra, candidatos e estados `extracted`, `missing`, `ambiguous`, `invalid` e `conflict`. O V2 representa valor resolvido como `PRESENT`, divergência como `CONFLICT`, leitura ambígua ou inválida como `UNRESOLVED` e ausência conforme a política de aplicabilidade já existente. |
| PT, ACT e administrativos | Os contratos dos 36 snapshots PT, 19 ACT e 23 administrativos não projetam um campo monetário escalar. Metas, ações, atribuições, objeto e outros textos podem conter cifras. Esses textos permanecem com o significado e a forma das famílias de origem. Parcerias descontinuadas também não têm contrato monetário. |
| API e manifesto TED | O processador da API mapeia `valorGlobal` ou `valor_global` do payload e o registra em `snapshot.api_payload`. O manifesto tem seu adaptador para esse payload. A coleção congelada não contém snapshot dessa origem. |
| Revisão e exportação para o dashboard | A fila de revisão consome o resultado V2 e os campos ausentes aplicáveis. O exportador do dashboard usa a projeção TED normalizada e tem um fallback preexistente para `api_payload`. Os consumidores analíticos convertem a saída para números e algumas projeções usam zero como fallback de apresentação. A distinção de ausência e zero foi verificada nos contratos do normalizador e do replay. |

## Inventário de valor global

O universo financeiro escalar contém dez TEDs. As duas linhas de plano são evidências relacionadas em Silver. Os valores anteriores, posteriores e esperados estão em reais.

| Família e processo | Identidade canônica e documento | Antes | Depois e esperado | Evidência e validação |
| --- | --- | ---: | ---: | --- |
| TED `60090.000165/2024-27` | `document:8080147` | 7.982.430,48 | 7.982.430,48 | Texto 184 e 189, tabela 6, linha 2, coluna 1, sob `VALOR DO TED`. Confirmado. |
| TED `60090.000453/2017-52` | `attachment:364767`, doc. `935996` | 1,00 | 3.587.600,00 | Previsão orçamentária e total do cronograma. Corrigido por concordância das duas evidências. |
| TED `60090.000567/2022-60` | `document:6254200` | 3.240.684,00 | 3.240.684,00 | Texto 203 e 208, tabela 6, linha 2, coluna 1. A distribuição orçamentária também declara o mesmo total incluindo custos indiretos. Confirmado. |
| TED `60090.000777/2021-77` | `document:4962706` | 9.695.000,00 | 9.695.000,00 | Texto 203 e 208, tabela 6, linha 2, coluna 1. Total do quadro de desembolso e do plano de aplicação concordam com a cláusula. Confirmado. |
| TED plano `60090.000840/2025-07` | `attachment:4663375`, doc. `9411345` | 2.500.000,00 | 2.500.000,00 | Texto 175 atribui o total ao TED. Cronograma e total do plano de aplicação corroboram. Confirmado como valor declarado **no plano**. |
| TED plano `60090.001286/2024-96` | `attachment:4638138`, doc. `9367095` | 450.000,00 | 450.000,00 | Texto 241 atribui o total ao TED. O cronograma registra o desembolso no mesmo valor. Confirmado como valor declarado **no plano**. |
| TED `60092.000087/2026-11` | `document:10143988` | 1.432.250,00 | 1.432.250,00 | Texto 216 e 221, tabela 1, linha 16, coluna 1. Declaração de `valor global do presente Termo de Execução Descentralizada`. Confirmado. |
| TED `60092.000266/2020-54` | `document:3554312` | 1.255.800,00 | 1.255.800,00 | Texto 267 e 272, tabela 6, linha 2, coluna 1. O total declarado na tabela 9 de desembolso também confere. Confirmado. |
| TED `60092.000353/2023-54` | `document:8090246` | 130.000,00 | 130.000,00 | Texto 181 e 186, tabela 6, linha 2, coluna 1. Confirmado. |
| TED `60093.000180/2022-83` | `document:6965090` | 2.224.080,00 | 2.224.080,00 | Texto 191 e 196, tabela 6, linha 2, coluna 1. Confirmado. |

## Inventário de seções com informação financeira

As identidades são as da tabela anterior. Os estados observados e as cifras das seções permaneceram iguais nas duas versões. Os campos são textuais no contrato, e a validação de uma cifra de referência no quadro não equivale à publicação de um campo escalar.

| Processo TED | `plano_aplicacao` antes e depois | `cronograma_desembolso` antes e depois | Evidência complementar e adjudicação |
| --- | --- | --- | --- |
| `60090.000165/2024-27`, `60092.000087/2026-11`, `60092.000353/2023-54` | Vazio | Vazio | As cifras verificadas são da cláusula global. Evidência insuficiente para preencher essas seções pelo instrumento. |
| `60090.000453/2017-52` | Vazio | Texto capturado com nove parcelas e total de 3.587.600,00 | Previsão orçamentária nas linhas 142–163 e desembolso nas linhas 164–200. Total do quadro confirmado. Parcelas nas linhas 193–195 têm leitura numérica degradada e não foram normalizadas. |
| `60090.000567/2022-60` | Vazio | Vazio | Tabela 7, linhas 4–6. Subtotal de despesa direta de 3.015.834,54, subtotal de custos indiretos de 224.849,46 e distribuição por exercício de 1.004.628,00, 1.231.428,00 e 1.004.628,00. Os rótulos sustentam distribuição orçamentária, com interpretação de cronograma de pagamento em aberto. |
| `60090.000777/2021-77` | Tabela 9, total de 9.695.000,00 | Vazio | A tabela 7 contém distribuição de desembolso de 3.696.000,00, 3.454.000,00 e 2.545.000,00, mais total de 9.695.000,00. A tabela 9 identifica custos indiretos de 455.000,00, 145.000,00 e 760.000,00. O cronograma existente na captura não é reconhecido pelo extrator de seção. |
| `60090.000840/2025-07` | Texto do PAD, linhas 349–372, com itens de 2.300.000,00 e 200.000,00 e total declarado de 2.500.000,00 | Texto das linhas 338–345, com desembolso de 2.500.000,00 em 09/2025 | A grafia do desembolso tem espaços inseridos pelo PDF. O cronograma físico-financeiro exibe 1.250.000,00 em duas linhas de metas, sob quadro que distingue unitário e total. A captura linearizada não permite atribuir com segurança a coluna de cada cifra. |
| `60090.001286/2024-96` | Texto do PAD, linhas 401–424, com itens de 209.000,00 e 241.000,00 | Texto das linhas 392–399, com desembolso de 450.000,00 em 12/2024 | O cronograma físico-financeiro exibe 225.000,00 em duas linhas de metas. A associação à coluna unitária ou total segue inconclusiva. |
| `60092.000266/2020-54` | Tabela 8, despesa prevista de 1.255.800,00 | Tabela 9, desembolsos de 753.480,00, 376.740,00 e 125.580,00 e total declarado de 1.255.800,00 | Rubrica explicitamente marcada como despesa sem custo indireto. Valores e significado dos dois quadros confirmados. |
| `60093.000180/2022-83` | Vazio | Vazio | Texto 217–239, totais por natureza de 198.000,00 e 2.026.080,00. A distribuição por natureza está documentada. O cronograma de pagamento não está evidenciado nesse quadro. |

Contrapartida e valor unitário não têm projeções escalares nos contratos da rodada. Custos indiretos, parcelas, desembolsos, subtotais e totais de tabela permanecem ligados à seção e ao rótulo observados. Cada um foi avaliado como conceito próprio antes de servir como evidência financeira.

## Implementação e impacto

- `backend/app/services/ted_normalizer.py` interpreta o valor junto de rótulo global, célula ou seção própria de TED. No formulário linearizado, compara previsão orçamentária e total do cronograma com conferência da cardinalidade da coluna de parcelas. Interpreta o token monetário completo com `Decimal`. Valores explícitos de fontes concordantes são aceitos e todas as evidências ficam disponíveis. Valores distintos para o mesmo conceito geram conflito. Formatos incertos, inválidos ou apresentados apenas por extenso ficam inconclusivos e rastreáveis. O algoritmo usa totais declarados.
- `backend/app/services/offline_reprocessor.py` leva o estado e o diagnóstico do global ao replay individual com a identidade conservadora recuperada do snapshot. `tests/test_ted_normalizer.py` e `tests/test_offline_reprocessor.py` adicionam oito testes sintéticos, incluindo valores brasileiros, zero, cláusulas e identificadores, percentuais, precisão, conceitos concorrentes, conflito texto/tabela, formulário linearizado e evidência V2.
- A comparação com a saída verificada da Etapa 3.3 confirmou um único valor escalar alterado entre os dez TEDs e entre as oito linhas legadas. O total aritmético das oito linhas do CSV passou de R$ 25.960.245,48 a R$ 29.547.844,48. Em três dos 131 artefatos de exportação e em dez dos 88 registros individuais mudou apenas a projeção monetária ou seu diagnóstico. A suíte e a comparação preservaram classificação, identidades, regras de elegibilidade, scores, publicação e proveniência dos demais campos.
- A rodada publicou dois PTs Gold, sete ACTs Gold, oito TEDs Gold legados, sete vencedores TED V2 e 22 documentos administrativos. O formulário de 2017 mantém sua publicação legada e a abstenção V2. O valor corrigido permanece como evidência V2 do próprio documento. Os dois planos continuam em Silver.

## Testes e revisão

| Execução | Testes | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Etapa 3.3, suíte completa | 767 | 757 | 6 | 4 | 0 |
| Etapa 4.1, foco TED, replay e higiene de segredos | 107 | 107 | 0 | 0 | 0 |
| Etapa 4.1, suíte completa | 775 | 765 | 6 | 4 | 0 |

As quatro falhas repetiram as mesmas asserções da Etapa 3.3.

| Teste preexistente | Asserção |
| --- | --- |
| `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2` | 0 sentinelas observadas, 9 esperadas. |
| `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline` | Métricas legadas da rodada divergem do golden master histórico. |
| `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts` | 22 conflitos observados, 21 esperados. |
| `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization` | 0 processos com múltiplas marcações Gold PT, 1 esperado. |

Dois replays offline em ordens opostas processaram 88 snapshots cada, com zero falhas e quatro JSONs auxiliares sem família documental. Os 131 artefatos de exportação e os 88 registros V2 individuais foram semanticamente equivalentes entre os replays, incluindo a ordem das evidências de cada registro. O validador verificou 655 referências após realocação, com zero quebras, divergências de hash ou mudanças de decisão. A comparação com a Etapa 3.3 conferiu ainda 18 referências de evidência monetária no sidecar TED e 18 no replay individual, todas resolvidas para a identidade e a captura corretas. Os 121 arquivos protegidos conferiram por SHA-256 com o inventário da Etapa 3.1. O diff completo e `git diff --check` foram revisados.

Os comandos foram executados com `OFFLINE_ONLY=true`, `DEBUG=false` e `PYTHONPATH=backend;.`. O replay e o validador executaram com `V2_DUAL_WRITE=true`. A primeira execução focada encontrou erros de ACL nos temporários do Python no Windows. A repetição dos testes focados e da suíte completa ocorreu fora dessa restrição de escrita. O relatório e os logs desta rodada usam saídas temporárias locais, ignoradas pelo Git.

```powershell
.venv/Scripts/python.exe -m unittest tests.test_ted_normalizer tests.test_ted_canonical_selection tests.test_ted_taxonomy tests.test_ted_field_policy tests.test_ted_field_consolidation tests.test_ted_provenance tests.test_offline_reprocessor tests.test_historical_backfill tests.test_secret_hygiene -q
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe _tmp_etapa_3_3/replay.py monetary_41_verified
.venv/Scripts/python.exe _tmp_etapa_3_3/verify.py monetary_41_verified
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_etapa_3_3/references_monetary_41
git diff --check
```

Os replays e os logs `replay_monetary_41_verified.log`, `full_monetary_41.log` e `references_monetary_41.log` estão em `_tmp_etapa_3_3/`. Uma repetição usa identificadores e destinos temporários novos.

## Limitações e próximas subetapas

A análise offline comprova a leitura do material congelado. A condição formal do formulário de 2017, o conteúdo dos documentos sem captura e o comportamento financeiro do payload de API continuam fora da evidência desta rodada. Em PDF, a leitura de valores escritos apenas por extenso e a distinção entre valor unitário e total em quadros com colunas degradadas continuam inconclusivas. A Etapa 4.4 recebe a recuperação estrutural dos cronogramas e planos de aplicação, inclusive a seção de desembolso presente na captura de `60090.000777/2021-77`. Número, ano, unidades, assinaturas, vigências e política de consolidação seguem no inventário da Etapa 3.3 para as subetapas correspondentes.

Commit independente da Etapa 4.1 `fix(ted): normalizar valor global com evidência monetária`. O hash está registrado no [relatório da Etapa 4.2](ETAPA_4_2_IDENTIFICACAO_DOCUMENTAL_INSTITUCIONAL.md).
