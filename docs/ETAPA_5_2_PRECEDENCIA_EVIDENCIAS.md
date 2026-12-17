# Etapa 5.2 — Precedência entre evidências documentais

**Status `IMPLEMENTED`, aguardando revisão humana.** Auditoria offline dos contratos do dashboard e das projeções documentais. A comparação usa uma cópia dos CSVs congelados e a recomposição a partir das capturas da baseline de 01/12/2026. Referências de trabalho em [Etapa 5.1](ETAPA_5_1_PROVENIENCIA_CAMPOS_CONSOLIDADOS.md), [Etapa 4.5](ETAPA_4_5_VALIDACAO_INTEGRADA_NORMALIZACAO.md) e [Etapa 4.3](ETAPA_4_3_NORMALIZACAO_TEMPORAL.md).

## Conferência da Etapa 5.1

O exportador anterior a 5.1 (`0589de4`) reproduziu as seis atribuições `act_gold` sobre os CSVs congelados. Em ambos os exportadores, o ramo ACT vence pela presença do rótulo, embora `act_gold=False` impeça preencher os dois limites estruturados. O exportador atual identifica `retained_silver` e declara `act_silver`. Nos seis casos, a saída conserva o mesmo rótulo e os limites estruturados vazios. `_confidence` devolve `high` para `act_gold` e seu padrão `low` para `act_silver`. O `quality_status` dos seis processos conferiu com o congelado.

| Processo | Fonte histórica confirmada | Intervalo preservado | Operandos reconhecidos na captura e validação do cálculo |
| --- | --- | --- | --- |
| `60090.000269/2020-16` | `document:5123692` | 2021-12-20 a 2026-12-19 | 5 anos, cláusula de última assinatura e observações em 14/12 e 20/12/2021. Cálculo inclusivo confirmado. O PT histórico tem as mesmas datas e era alternativa. |
| `60090.000615/2022-10` | `attachment:2852106` | 2022-06-24 a 2027-06-23 | A cláusula traz prazo **máximo** de 60 meses e marco de assinatura. Observações em 23/06 e 24/06/2022. A captura deixa a data singular e o término indeterminados. |
| `60093.000183/2021-36` | `document:7034184` | 2023-05-05 a 2028-05-04 | 60 meses a partir da assinatura. Observações em 27/04 e 05/05/2023. A escolha de 05/05 aparece no CSV histórico e a captura deixa a âncora singular em aberto. |
| `60090.001292/2025-24` | `attachment:4748821` | 2025-11-05 a 2030-11-04 | 5 anos a partir da assinatura. A data de 05/11/2025 é recuperável no CSV histórico, com sustentação material insuficiente como assinatura neste ACT. O PT EMA tem datas próprias de execução. |
| `60090.000702/2025-10` | `attachment:4828525` | 2026-01-05 a 2031-01-04 | 60 meses a partir da assinatura. Observações em 10/11/2025 e 05/01/2026. A última data aparece no CSV como âncora e fica em aberto na captura. |
| `60090.000590/2026-88` | `document:10342276` | 2026-08-31 a 2031-08-30 | 5 anos, cláusula de última assinatura e observações em 27/08 e 31/08/2026. Cálculo inclusivo confirmado. |

Nos quatro cálculos incompletos, as linhas de origem são identificadas e seus operandos históricos ficam preservados. As lacunas de evidência material incidem sobre a escolha do marco e, no primeiro desses quatro casos, também sobre a possibilidade de fixar o término. Essa verificação permite sustentar a fonte da saída congelada e declarar o estado de validação de cada cálculo.

Os 23 processos distintos da prévia estão nos dois universos. O CSV TED congelado acrescenta dez e o recomposto acrescenta oito. Apenas o universo congelado inclui `60090.000840/2025-07` e `60090.001286/2024-96`. Ambos estavam elegíveis como Gold no CSV TED histórico, estão ausentes da prévia e seus planos `attachment:4663375` e `attachment:4638138` ficam em Silver no replay. O universo recomposto tem zero processos exclusivos. A Etapa 5.1 preservou `_dashboard_base_rows`, e a reexportação antes e depois da Etapa 5.2 preservou as chaves nos dois universos. A matriz inclui 990 registros de campo no congelado e 930 no replay.

As contagens de 1.528 e 2.339 são ocorrências de caminho em posições de arquivos e campos embutidos. Os 98 destinos distintos passam a 102. A diferença líquida de 811 se decompõe em +784 no CSV V2 (27 → 811), +5 no dashboard legado (15 → 20), −2 na matriz (21 → 19) e +24 na fila (73 → 97). O cruzamento por arquivo e destino encontrou 1.497 ocorrências comuns, 842 acréscimos e 31 retiradas de ocorrências. Todos os 98 destinos anteriores continuam presentes. Os quatro destinos adicionais são os CSVs existentes da prévia, da classificação ACT, da auditoria PT e do memorando. A ampliação da auditoria e a repetição de caminhos em insumos, candidatos, alternativas e evidências explicam o aumento. O total mede referências persistidas e verificadas, incluindo evidências recuperadas de capturas existentes.

## Como a precedência é aplicada

1. `_preview_rows` escolhe a primeira prévia de cada processo normalizado. `_dashboard_base_rows` incorpora TEDs Gold legados ausentes da prévia. `_group_rows` limita as linhas elegíveis à chave do processo.
2. `_best_act_row` usa elegibilidade Gold, score e tamanho do objeto. `_best_pt_row` usa publicação Gold, score, campos capturados e tamanho do objeto. `_best_ted_row` usa Gold, validação e presença de caminho. Empates nesses `max` retêm a primeira linha. Memorando usa a primeira linha publicada do CSV de sua família. Essa camada fornece uma linha por família, antes da escolha por campo. O replay confirmou estabilidade semântica da amostra. Empates com valores distintos fora da amostra são uma limitação conhecida.
3. `resolve_field` aplica precedência por par função/relação. Depois da ordem declarada, a implementação usa origem e chave normalizada. O dashboard oferece um candidato por posição de precedência em cada resolução. Valores equivalentes e valores concorrentes continuam no V2. O número compara zeros iniciais e o texto compara espaços e caixa. No caso dos períodos, o valor é uma tupla com limite inicial, limite final e rótulo.
4. `DashboardProvenance` liga cada candidato à entrada usada, ao processo, à identidade e aos `FieldResult`/`FieldEvidence`. Para ACT/PT sem sidecar correspondente, recupera a trilha quando a captura permite. A prévia via PT mantém origem de prévia. O V2 registra condições de ausência, ambiguidade e falta de evidência, inclusive fontes materiais fora do documento principal.
5. `_primary_document` identifica o principal pela publicação legada TED, ACT, PT e pela categoria Parceria. A conclusão canônica V2 dos documentos permanece no sidecar. Os carregadores leem os mesmos contratos, e `normalization_review` usa os rótulos, flags e conflitos da exportação para a fila. `_overall_quality_status` conserva a fórmula existente, baseada nas condições documentais e de conflito. A classificação de qualidade da publicação não participa como uma hierarquia global de fontes.

## Matriz de precedência por campo

Na tabela, as setas indicam a ordem elegível. A coluna de alternativas descreve fontes descartadas e a revisão que depende de decisão. O inventário privado registra os vencedores, valores, estados, referências e concorrentes por processo. `ACT*` designa a linha ACT escolhida, inclusive o rótulo histórico Silver. `PT*` designa a linha PT escolhida, Gold ou Silver. As projeções documentais usam a linha e o contrato indicados.

| Campo(s) | Família, papel, ordem e elegibilidade | Alcance, fonte efetiva e alternativas |
| --- | --- | --- |
| `best_numero_acordo` | Instrumento ACT Gold com número elegível → cadastro `preview_numero_act` elegível → ausente. Sentinelas e placeholders são rejeitados. | A escolha representa o instrumento, com o ano quando disponível. Diferenças de zeros iniciais são equivalentes. Números de TED, identificadores do SEI e instrumentos apenas citados têm papéis próprios. |
| `best_parceiro` | Órgão convenente do ACT Gold → parceiro de PT* → prévia → ausente. Requer conteúdo na coluna. | PT que carrega a prévia mantém fonte material `preview_fallback`. O papel institucional provém da extração da família. Relação entre ente, representante e unidade e a representação de múltiplos partícipes pedem revisão de negócio. |
| `best_objeto` | Objeto do ACT Gold → objeto de PT* → prévia → ausente. Requer conteúdo na coluna. | O objeto de acordo, detalhamento de execução no PT e resumo cadastral podem coexistir. O objeto do TED é projetado separadamente. Comprimento só participa da escolha da linha dentro da família. |
| `best_vigencia_inicio`, `best_vigencia_fim`, `best_vigencia_raw` | ACT* com limites legados Gold ou rótulo → par de vigência calculado do mesmo ACT Gold por publicação em extrato, quando o legado desse ACT está vazio → limites de vigência do PT* → rótulo da prévia → ausente. | Os três slots vêm de um candidato. O complemento V2 requer vínculo identidade/processo, cálculo resolvido, extremos em dia e a mesma cláusula e publicação nos dois limites. Condição inválida mantém o fallback anterior. Silver ACT fica apenas no rótulo legado. Duração da prévia fica textual. A precisão mensal/anual e prazo de execução ficam disponíveis nos campos documentais. |
| `best_data_assinatura`, `best_datas_assinatura` | ACT Gold → PT* → primeiro memorando publicado com captura → ausente. A linha pode contribuir data singular normalizada ou lista de observações. | Data singular normalizada tem precedência na própria linha. Uma única observação distinta pode preencher o singular. Com várias datas e singular vazio, conserva-se a lista e a abstenção. Uma data de outro documento continua como alternativa com sua função. |
| `act_numero`, `act_numero_acordo`, `act_data_assinatura`, `act_data_inicio_vigencia`, `act_data_fim_vigencia` | Projeções do ACT Gold escolhido → vazio. | Aliases do contrato legado. As duas datas de vigência espelham o CSV ACT. O intervalo calculado e consumido pelo dashboard tem sua trilha no grupo `best_vigencia_*`. A assinatura singular espelha a decisão documental. |
| `act_orgao_convenente`, `act_objeto` | Órgão/objeto do ACT Gold quando preenchido → prévia → vazio. | Aliases com a respectiva origem em `source_act_parceiro` e `source_act_objeto`. A contribuição PT pertence ao `best_*`. |
| `pt_data_assinatura` | Assinatura singular do PT* → vazio. | Projeção da assinatura daquele plano. A lista permanece no contrato e na evidência da resolução quando usada. |
| `pt_vigencia_inicio`, `pt_vigencia_fim` | Extremos das colunas de vigência do PT Gold → vazio. | `prazo_*` e as linhas de cronograma permanecem no contrato do PT. O `best_vigencia_*` admite PT Silver com extremos elegíveis. Prazo de execução do PT EMA fica em `prazo_*`. |
| `memorando_data_assinatura` | Assinatura singular do primeiro memorando publicado com captura → vazio. | O administrativo é fonte de sua assinatura. A publicação administrativa V2 participa em separado na qualidade consolidada. |
| `ted_numero`, `ted_ano` | Identificação da linha TED Gold legada → vazio. | Número e ano são slots próprios do TED. Usados na composição de `documento_principal_numero`. |
| `ted_objeto`, `ted_valor_global`, `ted_situacao`, `ted_uf` | Bloco normalizado da linha TED Gold legada se qualquer um dos quatro campos está disponível → bloco do `snapshot.api_payload` persistido → vazio. | O fallback do bloco exige os quatro campos vazios no CSV e captura legível. O valor global mantém seu conceito e evidência. Cronograma, desembolso, planos, parcelas e contrapartida não participam desse slot. |
| `preview_numero_act`, `preview_parceiro`, `preview_objeto`, `preview_vigencia` | Cópia da primeira prévia com a mesma chave → vazio no universo exclusivamente TED. | Evidência cadastral e alternativas para as resoluções que a admitem. O rótulo de duração é mantido sem atribuir data-base. |
| `documento_principal_tipo`, `documento_principal_numero` | TED Gold legado, com número/ano disponíveis → ACT Gold, com número da linha → PT Gold, tipo sem número → Parceria, tipo sem número. | Identifica o principal conforme a política vigente. A escolha dos campos `best_*` segue a matriz. Formulário TED de 2017 permanece principal no legado e inelegível na decisão V2. |

Na arquitetura atual, `data_publicacao`, partícipes qualificados, papéis, representação, unidades descentralizadora/descentralizada e seus códigos de UG, orçamento e cronogramas, limites parciais e períodos de execução são mantidos em seus contratos documentais. A data de publicação do extrato é operando autorizado do ACT, com identidade própria. Os registros V2 de ACT guardam o papel do partícipe. PT guarda parceiro, observações cadastrais e o quadro de execução. TED vincula valor e unidade ao conceito e papel extraídos. Documentos administrativos adicionais guardam suas assinaturas e vínculos nos sidecars, com o memorando como a projeção administrativa do dashboard.

## Comparação offline e correções

O controle e a saída proposta usam o mesmo universo, as mesmas entradas normalizadas e as mesmas decisões documentais. O inventário privado registra, por proposta, as alternativas, as evidências, a regra anterior, a regra proposta, o resultado produzido e o risco. As duas provas sintéticas falharam primeiro com o valor incorreto esperado.

### Vigência

Em `08650.063489/2021-11`, a vigência passou de **2023-08-01 a 2026-07-31** (`pt_silver_structured`, PT `document:7366691`) para **2023-09-04 a 2026-09-03** (`act_gold`, ACT `document:7366509` com extrato `attachment:3569586`). A data explícita de publicação do extrato e a cláusula de três anos a partir da publicação são os operandos dos dois limites. O complemento já é autorizado por `act_field_policy` e calculado por `act_field_consolidation`. A política de precedência preferia o ACT, mas o dashboard lia os limites somente no CSV legado e recorria ao PT. Agora lê o par já adjudicado no sidecar do mesmo ACT, no ponto em que o CSV legado não fornece período. O PT, o rótulo cadastral de 36 meses e o PT concorrente `attachment:5078638` com período 2026-08-01 a 2029-07-31 seguem disponíveis para revisão. O dashboard preserva o risco de interpretar a relação entre períodos de trabalho e eventual prorrogação como decisão de negócio.

Os dois limites e o rótulo mudam juntos nos CSVs legado e V2. A origem muda para `act_gold` e a confiança de `medium` para `high`, como definido por `_confidence`. A trilha marca o sidecar, as duas identidades, as localizações e a regra `act.vigencia.related_publication`. A projeção legada `act_data_*_vigencia` continua a espelhar sua entrada. Captura ausente, identidade de outro processo, âncoras distintas, limites parciais ou invertidos mantêm a escolha de fallback.

### Assinaturas

O dashboard escolhia `max(datas_assinatura)` quando o singular estava vazio. ACT, PT e memorando aplicam `adjudicate_signature` para manter a observação plural quando não puderem atribuir uma data singular. A projeção respeita essa abstenção. A origem e confiança da **lista** são mantidas, com a lista e sua evidência no V2. Se a lista tiver apenas uma observação distinta, o fallback para o singular permanece e sua transformação é explícita. Em caso de listas idênticas, a abstenção singular é compatível com as mesmas observações. Dois valores singulares diferentes continuam visíveis como conflito. A alteração deixa em branco a coluna singular nos 12 casos abaixo, nos dois contratos do dashboard. O impacto é a retirada de uma data que a fonte não adjudicou.

| Processo | Data singular anterior → posterior | Fonte e lista preservadas |
| --- | --- | --- |
| `60093.000587/2017-43` | 2018-01-31 → vazio | `pt_silver_structured` · 2018-01-15, 2018-01-31 |
| `60092.000208/2017-25` | 2022-09-22 → vazio | `pt_gold` · 2022-09-14, 2022-09-22 |
| `60093.000125/2020-21` | 2020-07-27 → vazio | `act_gold` · 2020-07-24, 2020-07-27 |
| `60092.000220/2021-16` | 2022-09-09 → vazio | `pt_silver_structured` · 2022-08-04, 2022-09-09 |
| `60093.000183/2021-36` | 2023-05-05 → vazio | `act_gold` · 2023-04-27, 2023-05-05 |
| `60090.000445/2023-54` | 2023-08-11 → vazio | `act_gold` · 2023-08-10, 2023-08-11 |
| `60090.000572/2024-34` | 2024-12-18 → vazio | `act_gold` · 2024-12-05, 2024-12-12, 2024-12-16, 2024-12-18 |
| `60092.000322/2022-12` | 2025-05-27 → vazio | `pt_silver_structured` · 2025-05-07, 2025-05-27 |
| `60090.001393/2025-03` | 2026-01-22 → vazio | `pt_silver_structured` · 2026-01-19, 2026-01-22 |
| `60090.000702/2025-10` | 2025-11-07 → vazio | `pt_silver_structured` · 2025-09-08, 2025-11-07 |
| `60000.006323/2025-03` | 2025-10-10 → vazio | `memorando_gold` · 2025-10-09, 2025-10-10 |
| `60090.001314/2025-56` | 2026-07-20 → vazio | `pt_silver_structured` · 2026-07-17, 2026-07-20 |

O CSV legado apresenta 17 células diferentes, com 12 datas singulares removidas e cinco células do intervalo ACT, incluindo fonte e confiança. `quality_status` e `normalization_issues` conferiram nos 31 processos. A matriz de divergências reflete o novo período e sua origem. A fila mantém 195 entradas. A reexportação dos CSVs congelados produziu os mesmos valores e trilhas antes e depois da Etapa 5.2.

## Inventário para a Etapa 5.3

O arquivo local `_tmp_etapa_3_3/inventario_precedencia_52_privado.json` contém 1.920 registros de matriz e 13 propostas comparadas com o resultado efetivo. As 201 entradas de conflitos e contexto incluem 35 estados `CONFLICT` de envelopes individuais, 66 pares apresentados ao resolvedor, 12 abstenções singulares e 88 registros de candidatos de outras linhas ou sidecars. As contagens têm unidades diferentes e podem se referir ao mesmo documento. Os pares carregam identidades quando recuperáveis, fonte, função, referências, observações, regra e valor selecionado. Uma ocorrência de `CONFLICT` no dashboard pode representar tuplas ou textos distintos e requer leitura contextual antes de servir como conflito de negócio.

| Caso | Evidência e resultado vigente | Coexistência e revisão pendente |
| --- | --- | --- |
| Assinatura singular em ACT, PT, TED ou administrativo | As observações de mesmo documento ficam nas listas e nas evidências. A seleção no dashboard conserva a fonte da lista e, quando aplicável, a abstenção singular. | As observações distintas coexistem. Escolher um ato ou encerrar a ambiguidade singular exige fundamento na cláusula, no papel ou em revisão documental. Assinaturas de documentos diferentes têm escopos próprios. |
| Vigências e períodos em `08650.063489/2021-11` | A cláusula do ACT e o extrato sustentam o intervalo 2023-09-04 a 2026-09-03. Os dois PTs sustentam períodos próprios e a prévia informa duração. | Os documentos podem descrever períodos diferentes. A conclusão sobre extensão ou sobreposição exige interpretar os PTs e o vínculo de seus prazos com o instrumento. |
| Duração cadastral e limites documentais | `2021-12-20..2026-12-19` e `60 meses` em `60090.000269/2020-16` preservam as respectivas fontes. | Informações complementares com granularidades diferentes e sem evidência de divergência temporal nesse caso. |
| Partícipe, ente, representante e unidade | Em `60090.000590/2026-88`, Estado do Acre, SECC e rótulo composto estão disponíveis. Em `60090.000572/2024-34`, o ACT tem UFAM e a prévia agrega instituições. O dashboard conserva o parceiro do ACT. | Cabe revisar a representação de múltiplos papéis e partícipes. Sigla, nome por extenso e menção de unidade podem coexistir. A disputa documental de `unidade_responsavel` em `60093.000125/2020-21` permanece no contrato do ACT. |
| Objeto do acordo, detalhes do PT e cadastro | As alternativas continuam ligadas à cláusula, à linha do plano ou à prévia. | Revisão determina se a divergência é de escopo ou se duas fontes reivindicam o mesmo objeto. |
| Valor global e cronograma em `60090.000777/2021-77` | O valor global do TED e o total do cronograma têm observações independentes. | Conceitos coexistentes, inclusive quando os montantes coincidem. A política vigente os publica em seus respectivos campos documentais. |

## Verificação e preservação

- Dois replays integrais leram os mesmos 88 snapshots em ordens opostas, sem erros e com quatro JSONs auxiliares sem família em cada execução. Os 88 envelopes e os 131 artefatos de cada árvore foram semanticamente equivalentes. A comparação normalizou os caminhos contra cada raiz e preservou a ordem das células e evidências. Os 127 artefatos fora das quatro saídas consolidadas conferiram com a Etapa 5.1.
- Os resultados continuam em dois PTs Gold, sete ACTs Gold, oito TEDs Gold legados, sete vencedores canônicos TED V2 e 22 administrativos publicados. A abstenção V2 de `attachment:364767` e o valor global legado de R$ 3.587.600,00 para `60090.000453/2017-52` conferiram. `60092.000266/2020-54` conserva 12/2020. `60090.000777/2021-77` conserva o total declarado de R$ 9.695.000,00 no cronograma e o valor global com regras e posições independentes. Os contratos documentais de instituições e UG conferiram com a Etapa 5.1.
- INPE e EMA mantêm as identificações institucionais. `4747606` e `6872406` permanecem em Silver, com seus meses observados. A comparação documental preservou a granularidade anual, os resumos e a captura de `6256890` e a ausência das oito associações ambíguas. O verificador reconferiu as 28 linhas das quatro tabelas PT e as 436 tabelas em 52 capturas. Os cinco campos recuperados na Etapa 4.5 conservam regra, material e identidade.
- Depois da preparação dos caminhos portáteis, publicação e realocação, o validador encontrou **2.347 ocorrências em 103 destinos**, com zero quebras, zero divergências de hash dos destinos e zero alterações canônicas. Os oito acréscimos frente à Etapa 5.1 estão no CSV V2, e o destino adicional é `v2/act_normalizado.v2.json`. A checagem independente cruzou 401 referências tipadas com processo e identidade. A reexportação na árvore realocada produziu os mesmos quatro outputs consolidados.
- Os **121 arquivos da baseline** conferiram individualmente com os SHA-256 do manifesto histórico. O digest conjunto é `f6f14994f6160aa6ebfa7a139bf2fcc4ae9dd9a2d8427ce7fe41fde1abb9a3be`.

## Testes e revisão

A suíte focada aprovou **85 testes**. A suíte completa de controle reproduziu os 809 testes da Etapa 5.1. A execução final registrou **811 testes, 801 aprovados, seis ignorados, quatro falhas históricas e zero erros**. O acréscimo de dois testes cobre os operandos de publicação e a compatibilidade entre abstenção e evidência equivalente. O teste existente de proveniência foi atualizado para cobrir Gold com lista ambígua, PT concorrente e sua evidência. A suíte focada inclui regras de ACT Gold e Silver, preview, fallback, isolamento, contratos monetários e temporais, qualidade, forma dos CSVs, realocação e seleção documental. A execução inicial no sandbox encontrou ACLs de temporários. Uma execução sobreposta de testes de publicação disputou seu diretório fixo. A repetição isolada e a execução final eliminaram ambos os erros ambientais.

As quatro falhas históricas foram confirmadas pelo nome e pela asserção.

- `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2` encontrou zero sentinelas e esperava nove.
- `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline` encontrou divergência nas métricas legadas do golden master.
- `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts` encontrou 22 conflitos e esperava 21.
- `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization` encontrou zero processos com múltiplas marcações Gold PT e esperava um.

Comandos usados com `OFFLINE_ONLY=true`, `DEBUG=false` e `PYTHONPATH=backend;tests` para os testes focados, `backend;.` para a suíte completa e `backend;scripts` para as rotinas privadas. O replay usa `V2_DUAL_WRITE=true`.

```powershell
.venv/Scripts/python.exe -m unittest test_dashboard_exporter test_dashboard_field_resolver test_normalization_review test_artifact_references test_dashboard_data test_dashboard_streamlit_data test_dashboard_portfolio test_dashboard_rebuild test_document_temporal_normalization test_ted_tabular_sections test_pt_execution_structure
.venv/Scripts/python.exe -m unittest discover -s tests
.venv/Scripts/python.exe _tmp_etapa_3_3/run_integrated_45.py precedence_52_before
.venv/Scripts/python.exe _tmp_etapa_3_3/run_integrated_45.py precedence_52
.venv/Scripts/python.exe _tmp_etapa_3_3/audit_precedence_52.py
.venv/Scripts/python.exe scripts/validate_artifact_references.py _tmp_etapa_3_3/precedence_52_forward _tmp_etapa_3_3/references_precedence_52_verified
.venv/Scripts/python.exe scripts/check_secret_hygiene.py
git diff --check
```

O verificador da Etapa 5.1 também foi aplicado às raízes desta etapa. O diff completo foi revisado para conferir fluxo de precedência, compatibilidade, mudanças acidentais, higiene de segredos e preservação dos artefatos protegidos. A análise está limitada a capturas e contratos offline, incluindo os quatro cálculos históricos incompletos e a adjudicação pendente dos papéis e conflitos documentais. O desempate legado entre linhas de mesma posição continua vigente e sua estabilidade foi observada nestas entradas.

| Arquivo | Alteração |
| --- | --- |
| `backend/app/services/dashboard_exporter.py` | Aplica o par de vigência autorizado antes do fallback do PT e respeita a abstenção de assinatura singular. |
| `backend/app/services/dashboard_provenance.py` | Consome o cálculo V2 com identidade e operandos verificados e vincula os dois limites à cláusula e à publicação. |
| `tests/test_dashboard_exporter.py` | Verifica precedência, abstenção, alternativa, marcadores incompatíveis, perda de insumo, isolamento e proveniência em exportação. |
| `docs/ETAPA_5_2_PRECEDENCIA_EVIDENCIAS.md` | Registra a matriz, o controle comparativo, as pendências e a revisão técnica. |

Branch `refactor/normalizacao-pipeline-v2`, HEAD `9052f0ba8ea412af532afcf2f7d9ccf0c1673cdf` e índice limpo. A coleta, o Selenium, a classificação documental e a interface ficam fora do diff. O inventário e as saídas de auditoria ficam locais. A Etapa 5.3 aguarda autorização futura. Mensagem de commit sugerida `fix(consolidacao): corrigir precedencia entre evidencias documentais`.
