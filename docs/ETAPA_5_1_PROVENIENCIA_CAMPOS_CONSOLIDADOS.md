# Etapa 5.1 — Proveniência dos campos consolidados

**Status `IMPLEMENTED`, aguardando revisão humana.** A referência é a [validação integrada da Etapa 4.5](ETAPA_4_5_VALIDACAO_INTEGRADA_NORMALIZACAO.md) e seu inventário privado da consolidação. A investigação usa a baseline de 01/12/2026, seus CSVs de entrada e replays em cópias isoladas.

## Produtores, resolução e consumidores

| Passagem | Contrato e função |
| --- | --- |
| Captura → normalização | Os exportadores PT, ACT, TED e administrativo escrevem CSVs legados e sidecars documentais. `DocumentIdentity` guarda os IDs de processo, documento e anexo. `FieldResult` e `FieldEvidence` carregam estado, observação, regra, localização e documento da evidência. |
| Prévia → universo | `_dashboard_base_rows` usa a primeira linha de preview por processo normalizado e inclui TEDs Gold legados fora desse conjunto. A prévia material vem de `parcerias_vigentes_latest.csv`. |
| Linha por família | `_best_act_row` ordena por elegibilidade Gold, score e comprimento do objeto. `_best_pt_row` usa publicação Gold, score, campos capturados e comprimento do objeto. Empates conservam a primeira linha. `_best_ted_row` usa Gold, validação e caminho. `_first_row` usa o primeiro memorando publicado no CSV legado. |
| Linha → valor | `_best_numero`, `_best_partner`, `_best_object`, `_best_vigencia` e `_best_data_assinatura` passam candidatos para `resolve_field`. Cada candidato leva os insumos efetivamente lidos e conserva sua família, função e relação. Conflitos continuam dependendo dos valores e da política de resolução. Valores equivalentes continuam disponíveis como alternativas com sua própria origem. |
| Publicação → documento principal | `_primary_document` usa TED Gold legado, ACT Gold, PT Gold e a categoria Parceria, nessa ordem. A coluna `v2_primary_document_identity` guarda o documento escolhido e o estado documental verificável. O estado canônico V2 pertence ao candidato no sidecar. A eleição do principal legado pode coexistir com uma abstenção canônica V2. |
| Resolução → CSV legado e V2 | `dashboard_exporter` escreve `dashboard_ready_latest.csv`, `dashboard_ready_v2_latest.csv` e a matriz de divergências. `DashboardProvenance` lê referências exatas dentro da raiz e confere o processo, a identidade persistida e o campo da linha selecionada. Sidecars documentam evidências quando correspondem à linha. Para PT Silver e entradas ACT sem sidecar correspondente, a trilha pode ser reproduzida pelos construtores documentais a partir da captura e do preview disponível. |
| CSV → consumidores | `normalization_review` usa os rótulos legados para apontar uso de preview e vigência sem datas. `dashboard_data` e `dashboard_streamlit_data` disponibilizam os campos aditivos no modo V2. `dashboard_portfolio` e `partnerships_active` propagam as etiquetas existentes e mantêm suas regras de apresentação. `artifact_references` valida as referências embutidas na publicação e na realocação. |

## Diagnóstico e correção

- **Vigência ACT.** `_best_vigencia` bloqueava os limites estruturados de um ACT sem Gold, mas aceitava `_period_label(act_row)` do mesmo candidato. O rótulo `act_gold` havia sido associado à posição do ACT na precedência. A vigência de ACT Silver continua podendo vencer nessa condição e é declarada `act_silver`. Uma linha ACT sem confirmação de camada usa `act_normalized`. O campo legado de confiança segue o nível padrão `low` para essa origem e a qualidade consolidada continua calculada por `_overall_quality_status`.
- **Fallback ACT e PT.** A projeção de órgão e objeto do ACT usa o mesmo candidato para copiar valor e origem do fallback. Quando a linha PT carrega um parceiro ou objeto copiado da prévia, o artefato efetivo é o CSV da prévia. Em `60090.000692/2021-99`, dois PTs empatados mudaram de ordem no replay e carregavam o mesmo valor de preview. A resolução registra o papel do PT na escolha e a origem efetiva na prévia. No caso de limites derivados que envolvem uma assinatura documental, os insumos documentais continuam disponíveis.
- **Campos calculados.** Vigências ACT verificadas no legado levam as observações do cálculo e os insumos identificados, como as datas de assinatura. Uma vigência calculada com extrato no V2 permanece como evidência concorrente, inclusive quando os limites coincidem com o legado. A seleção da maior data de uma lista continua vigente no dashboard e aparece com a transformação `dashboard.signature.max_from_list` e as observações da lista. A formação do rótulo de período fica explícita em `dashboard.period_label`.
- **TED e memorando.** Valores TED projetados do CSV são ligados à respectiva linha. Quando o ramo legado lê `snapshot.api_payload`, a trilha usa `ted_api_payload` e localiza o conteúdo externo na captura já persistida. A escolha do ramo continua valendo para o bloco inteiro. O memorando contribui com a evidência da assinatura quando sua linha é escolhida, com publicação legada e decisão Gold V2 registradas separadamente.
- **Compatibilidade.** O CSV legado mantém colunas, valores e regras de escolha. O V2 mantém `source`, `rule_id` e `conflicts` e acrescenta o estado da escolha, a confiança, o candidato, as alternativas, os insumos e seus diagnósticos. `v2_projected_fields` rastreia os espelhos ACT, PT, TED e do memorando. Texto, célula, preview, evidência derivada ou externa são descritos quando o contrato os sustenta. A referência e os IDs tipados preservam a identidade no V2 consolidado. Os URLs de origem permanecem no contrato documental.

## Seis vigências de 01/12/2026

Nos seis casos, a baseline registra os limites estruturados vazios, `act_gold=False` e o intervalo abaixo como rótulo de `act_gold`. A auditoria confrontou o dashboard congelado, o CSV histórico `act_classificacao_latest.csv`, o PT e a prévia disponíveis, o exportador anterior aplicado aos mesmos CSVs e o replay documental atual. Os intervalos coincidentes, isoladamente, seriam insuficientes para identificar a origem, inclusive no primeiro caso, em que o PT histórico tinha os mesmos limites. A reprodução do ramo, com o candidato ACT identificado e a precedência original, confirma a causa do rótulo nas entradas congeladas. A instrumentação da execução original por campo está indisponível.

| Processo | Rótulo histórico | Linha ACT Silver usada com os CSVs congelados e verificação material | Replay documental atual |
| --- | --- | --- | --- |
| `60090.000269/2020-16` | 2021-12-20 a 2026-12-19 | `document:5123692`. Cálculo confirmado pela cláusula de última assinatura. O PT `5123898` tinha os mesmos limites. | ACT Gold, mesmos limites, ambos estruturados. |
| `60090.000615/2022-10` | 2022-06-24 a 2027-06-23 | `attachment:2852106`. Cálculo histórico incompleto. Sem PT ou preview de vigência na entrada. | Sem vigência. A cláusula de prazo máximo e as assinaturas distintas ficam disponíveis para revisão. |
| `60093.000183/2021-36` | 2023-05-05 a 2028-05-04 | `document:7034184`. Cálculo histórico incompleto. O PT histórico registra outros limites. | Preview de 60 meses, embora haja ACT Gold. O fallback de assinatura singular continua selecionando 2023-05-05 da lista do ACT. |
| `60090.001292/2025-24` | 2025-11-05 a 2030-11-04 | `attachment:4748821`. Cálculo histórico incompleto. O PT do EMA registra execução até 2030-11-05. | Preview de 60 meses. O PT Gold continua sendo a fonte do parceiro EMA. |
| `60090.000702/2025-10` | 2026-01-05 a 2031-01-04 | `attachment:4828525`. Cálculo histórico incompleto. Os PTs históricos têm valores divergentes ou ausência. | Preview de 60 meses. O parceiro INPE vem do PT Silver `4747606`, que conserva a precisão mensal. |
| `60090.000590/2026-88` | 2026-08-31 a 2031-08-30 | `document:10342276`. Cálculo confirmado pela cláusula de última assinatura. O PT histórico registra outros limites. | ACT Gold, mesmos limites, ambos estruturados. |

A correção mantém os seis intervalos históricos na reexportação dos CSVs congelados e declara `act_silver` nos seis. No replay documental atual, nenhuma das seis contradições volta a ocorrer. Um cálculo que o normalizador atual não reproduz a partir da captura fica marcado como incompleto mesmo quando o CSV histórico permite determinar sua linha de origem.

## Inventário por processo e campo

O inventário local `_tmp_etapa_3_3/inventario_proveniencia_51_privado.json` reúne os valores e as fontes anteriores e efetivas, tipo e caminho do documento, estados documentais, registro principal, regras, evidências e alternativas. Inclui os 33 processos congelados e os 31 processos recompostos. Os processos `60090.000840/2025-07` e `60090.001286/2024-96` estão apenas no universo do dashboard congelado. Seus planos TED continuam disponíveis em Silver; a reexportação documental atual preserva sua inelegibilidade Gold. A unidade de contagem é a coluna de negócio por processo, inclusive limites de vigência e os campos de assinatura singular e plural. Os indicadores de disponibilidade, os scores e os diagnósticos servem de contexto para essas entradas.

As origens verificadas têm a trilha do candidato e a evidência material correspondente. Uma origem incompleta identifica a entrada disponível com um ou mais elementos materiais sem confirmação. Uma origem não verificável preserva o valor e declara o impedimento de rastrear a evidência. A ambiguidade de vinculação é registrada quando mais de um registro V2 corresponde à mesma referência e identidade. Ausência e inaplicabilidade têm estados próprios no inventário. A categoria Parceria, por exemplo, representa um principal sem documento identificado por essa política.

| Escopo auditado | Processos | Campos | Verificados | Incorretos após correção | Incompletos | Ambíguos | Não verificáveis | Ausentes | Não aplicáveis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Reexportação dos CSVs congelados | 33 | 990 | 200 | 0 | 108 | 0 | 0 | 262 | 420 |
| Replay documental atual | 31 | 930 | 303 | 0 | 0 | 0 | 0 | 262 | 365 |

As 108 entradas históricas incompletas retêm a trilha até a entrada disponível. As seis origens incorretas foram medidas antes da correção na vigência exibida. A tabela pós-correção contabiliza cada intervalo histórico preenchido como um rótulo, com seus dois limites estruturados ausentes. Os CSVs legados do replay atual são equivalentes antes e depois da mudança, com referências comparadas contra a raiz portátil. A comparação dos CSVs históricos reexportados encontrou somente seis alterações de rótulo de origem, seis de confiança associada e o reflexo dos seis rótulos na matriz de divergências. Valores, indicadores Gold, `quality_status`, precedência e decisões documentais conferiram.

## Preservação das etapas anteriores

- PT mantém as 28 linhas tabulares verificadas nas T16 de `5123898`, T14 de `8975747`, T5 de `10342499` e T11 de `9705966`. O PT `6256890` permanece com os resumos `metas_raw` e `acoes_raw` e sem as oito associações ambíguas. O inventário tabular preserva as células originais da captura.
- TED `60090.000777/2021-77` mantém o total declarado de R$ 9.695.000,00 no cronograma da T7 de `4962706`. O valor global tem observações independentes, no texto/T6 e sob regra própria. O TED `60090.000453/2017-52` conserva R$ 3.587.600,00 no legado e a abstenção canônica do formulário no V2. `60092.000266/2020-54` mantém o número 12/2020.
- Os cinco campos recuperados na Etapa 4.5 permanecem nos envelopes. `cronograma_desembolso` no anexo `364767` e `plano_aplicacao` e `cronograma_desembolso` nos anexos `4663375` e `4638138` mantêm regra, trecho e identidade na evidência, com o caminho da captura no diagnóstico.
- INPE e EMA preservam sua identificação institucional. A granularidade anual e mensal permanece nos contratos documentais. Os PTs `4747606` e `6872406` permanecem em Silver. As decisões da Etapa 4.4 continuam em dois PTs Gold, sete ACTs Gold, oito TEDs Gold legados, sete vencedores TED V2 e 22 administrativos publicados.

## Políticas e pendências para a Etapa 5.2

| Campo | Ordem, elegibilidade e fallback vigentes | Dependências, efeito e questão a rever |
| --- | --- | --- |
| Número do acordo | ACT Gold com número elegível, depois preview com número elegível. Sentinelas e placeholders ficam fora. Zeros iniciais equivalentes são comparados semanticamente. | Número/ano do TED e número do principal têm origens próprias. Definir quando a identidade de um instrumento relacionado deve aparecer sem substituir o número do principal. |
| Parceiro e objeto | ACT Gold com campo preenchido, PT escolhido com campo preenchido e preview direto. PT conserva o seu lugar na resolução mesmo se carregar um valor da prévia. | Autoridade e papel das instituições e especificidade dos objetos concorrentes. A resolução independente do parceiro evita associá-lo automaticamente ao principal. |
| Vigência | ACT escolhido com limites elegíveis ou rótulo disponível, depois PT escolhido com limites, depois duração ou rótulo do preview. A tupla de início, fim e rótulo participa da escolha. | Distinguir execução, vigência, duração e marco. `08650.063489/2021-11` usa os limites do PT Silver, enquanto o ACT principal tem cálculo V2 por publicação em extrato. `60090.001292/2025-24` e o INPE mostram efeitos de execução e granularidade. Exige decisão sobre autoridade entre evidências. |
| Assinatura | ACT Gold, PT escolhido e primeiro memorando com captura. Cada candidato pode usar a maior data da lista quando o singular está vazio. | A lista é evidência de observações plurais. Decidir quando publicar uma assinatura singular e quando há base para vigência. Casos de ambiguidade e granularidade foram registrados para a Etapa 5.3. |
| Projeções e principal | Aliases de parceiro e objeto do ACT usam ACT Gold e depois preview. Demais espelhos ACT exigem Gold. PT projeta assinatura da linha selecionada e limites quando Gold. Memorando projeta assinatura com captura. TED exige Gold legado e usa os campos normalizados quando o bloco tem dados, com fallback ao payload já persistido. Principal segue TED, ACT, PT e Parceria. | Em 2017, TED principal legado e abstenção V2 coexistem. As regras de disponibilidade e papel de cada documento definem elegibilidade. Uma eventual mudança de publicação exige decisão separada. |

O inventário privado inclui a seleção e os concorrentes elegíveis em cada grupo, as demais linhas e as evidências do sidecar, além das dependências e pontos de decisão. Permanece a regra de desempate entre linhas PT empatadas. A escolha observada de um PT quando a evidência material é de preview deixou de atribuir ao portador a origem do campo. Os critérios de qualidade consolidada permanecem para a Etapa 5.4.

## Testes e revisão

- A suíte focada aprovou **83 testes** de exportação, resolução, fila, portabilidade, carregadores do dashboard e regressões temporal e tabular. Os casos específicos cobrem ACT Gold, ACT Silver com rótulo legado Gold, preview com e sem ACT Gold, PT Silver, valores equivalentes e evidências de identidade distinta, texto, tabela, cálculo composto, fallback de TED, valor sem evidência suficiente, isolamento de processos e empate de PT portador de preview com ordem invertida.
- A suíte completa executou **809 testes, com 799 aprovados, seis ignorados, quatro falhas históricas e zero erros**. São cinco testes novos frente à Etapa 4.5. A primeira execução no sandbox encontrou erros de ACL nos temporários do Windows. A execução offline com acesso aos temporários eliminou os erros ambientais.

As quatro falhas históricas foram reproduzidas nominalmente.

- `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`. Zero sentinelas observadas e nove esperadas.
- `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline`. Divergência nas métricas do golden master legado.
- `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts`. 22 conflitos observados e 21 esperados.
- `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization`. Zero processos com múltiplas marcações Gold PT e um esperado.

Com `OFFLINE_ONLY=true`, `DEBUG=false` e `PYTHONPATH=backend;tests` na suíte focada e `backend;.` na completa, foram usados os comandos abaixo. Os scripts privados de replay e auditoria usam `PYTHONPATH=backend;scripts` e `V2_DUAL_WRITE=true`.

```powershell
.venv/Scripts/python.exe -m unittest test_dashboard_exporter test_dashboard_field_resolver test_normalization_review test_artifact_references test_dashboard_data test_dashboard_streamlit_data test_dashboard_portfolio test_dashboard_rebuild test_document_temporal_normalization test_ted_tabular_sections test_pt_execution_structure
.venv/Scripts/python.exe -m unittest discover -s tests
.venv/Scripts/python.exe _tmp_etapa_3_3/run_integrated_45.py provenance_51
.venv/Scripts/python.exe _tmp_etapa_3_3/audit_provenance_51.py
.venv/Scripts/python.exe scripts/validate_artifact_references.py _tmp_etapa_3_3/provenance_51_forward _tmp_etapa_3_3/references_provenance_51_final
.venv/Scripts/python.exe _tmp_etapa_3_3/verify_provenance_51.py
.venv/Scripts/python.exe scripts/check_secret_hygiene.py
git diff --check
```

## Determinismo e integridade

Os dois replays processaram os **88 snapshots** em ordens opostas, com quatro JSONs auxiliares sem família e zero erros. A comparação normalizou as referências contra suas raízes, preservou a ordem das células e das evidências em cada registro e conferiu os quatro outputs consolidados. Os **131 artefatos** de cada árvore de replay e os **88 envelopes** foram equivalentes entre si. Os 127 artefatos fora dos quatro outputs consolidados e os 88 envelopes também conferiram com a Etapa 4.5.

A auditoria reconferiu as 436 tabelas nas 52 capturas tabulares. Após publicação e realocação da árvore auditada, o validador encontrou **2.339 referências em 102 destinos, zero quebras, zero divergências de hash dos destinos e zero alterações canônicas**. As 1.528 referências da Etapa 4.5 permanecem acessíveis. A auditoria V2 acrescenta 811 ocorrências no CSV consolidado e quatro destinos de entrada, incluindo a prévia e CSVs de normalização que servem de evidência. A checagem independente cruzou 394 referências tipadas com a identidade e o processo do snapshot. A reexportação na árvore realocada produziu os mesmos quatro outputs consolidados. A reexportação dos CSVs históricos em cópia separada também teve zero quebras nas 1.270 referências verificadas.

Os **121 arquivos da baseline** mantiveram os SHA-256 do manifesto histórico, com digest conjunto `f6f14994f6160aa6ebfa7a139bf2fcc4ae9dd9a2d8427ce7fe41fde1abb9a3be`. A revisão do diff conferiu o escopo, o índice, a higiene de segredos e as referências portáteis. A execução foi offline. A coleta, as rotinas Selenium e a interface estão fora do diff.

## Arquivos e histórico Git

| Arquivo | Alteração |
| --- | --- |
| `backend/app/services/dashboard_exporter.py` | Vincula candidatos aos insumos escolhidos, corrige a origem da vigência ACT e exporta as trilhas aditivas. |
| `backend/app/services/dashboard_provenance.py` | Reconcilia a entrada selecionada com os contratos de evidência existentes e declara as limitações da origem. |
| `backend/app/services/artifact_references.py` | Inclui os novos campos de auditoria na verificação de referências embutidas. |
| `backend/app/services/dashboard_data.py` e `dashboard_streamlit_data.py` | Expõem a coluna aditiva aos carregadores V2. |
| `tests/test_dashboard_exporter.py` | Acrescenta cinco regressões sintéticas e verificações com a saída exportada e realocada. |
| Este relatório | Registra evidências, replays, limitações históricas e políticas para revisão humana. |

A branch é `refactor/normalizacao-pipeline-v2` e o HEAD permanece `7bbc7b5a5d29af868869d710d4d871e9e76d4dbf`, com índice limpo. As mudanças anteriores das Etapas 4.3, 4.4 e 4.5 permanecem no worktree. O histórico proposto mantém 4.3 e 4.4 juntas e 4.5 em commit independente, após conferência dos hunks compartilhados do reprocessador conforme o relatório anterior. Nenhum commit foi criado. Mensagem sugerida para a Etapa 5.1, `fix(consolidacao): vincular campos a proveniencia efetiva`.
