# Etapa 3.3 — Validação integrada da classificação e seleção canônica

**Status IMPLEMENTED, aguardando revisão humana.** A revisão humana aprovou a Etapa 3.2, registrada como `VALIDATED` em seu relatório e no commit `5d4808f8a12094b72852af86e6579c26291aab4f` (`fix(ted): distinguir instrumentos de documentos relacionados na selecao canonica`). O commit contém seis arquivos exclusivos da Etapa 3.2. Os 121 testes focados passaram antes do commit. A atualização preexistente do relatório da Etapa 3.1 permanece no diretório de trabalho.

## Matriz de integração

A referência é a coleta congelada de 01/12/2026. O replay individual avalia cada snapshot e preserva sua referência de origem. Os exportadores de família executam a seleção por processo e geram os CSVs e sidecars usados pelos consumidores. O resolvedor usa o caminho relativo completo ao localizar uma referência. A chave canônica usa o processo e o identificador tipado `document:` ou `attachment:`. Em cada chamada de `select_canonical`, a família e o processo delimitam o conjunto de `CanonicalCandidate` já elegíveis e pontuados.

| Família | Snapshots | Fonte da elegibilidade e da decisão | Saída da Etapa 3.2 → 3.3 | Consumo e evidência |
| --- | ---: | --- | --- | --- |
| PT | 36 | Validação documental, completude e chave tipada. Seletor comum por processo, piso 0 e margem 1. | 2 Gold → 2 Gold. Auditoria com 33 inelegíveis e um concorrente Silver não selecionado. | CSV Gold e alias byte a byte, auditoria com score e decisão, sidecar V2 com os dois vencedores. O exportador do dashboard consulta a auditoria. |
| ACT | 19 | Função instrumental, afinidade processual, validação e chave tipada. Seletor comum por processo, piso 0 e margem 1. O alias Gold fica fora da disputa entre os 18 candidatos. | 7 → 7 Gold. Os mesmos 11 registros inelegíveis ficaram em Silver. | CSV Gold, auditoria, inventário, diagnóstico de campos e sidecar com os 18 candidatos. O exportador do dashboard consulta auditoria e status da captura. |
| TED | 10 | O legado parte do status de captura e revalida conteúdo e função no exportador. O V2 exige aquisição verificável, função instrumental, chave tipada e score de qualidade, com piso 2 e margem 1 por processo. | 8 → 8 Gold legados e 7 → 7 vencedores V2. Dez linhas no sidecar, das quais três ficam bloqueadas. | CSV legado, diagnóstico, status e sidecar. O consumidor V2 consulta `document_gold_decision` por processo e `legacy_json_name`. |
| Administrativos | 23 | Publicação por documento conforme status, validação do conteúdo e evidência. O gate documental V2 avalia a publicação sem disputa canônica. | 22 → 22 documentos. São 14 notas técnicas, três memorandos, três despachos e dois ofícios. | CSV administrativo, CSV de memorandos e sidecar. O consumidor do gate usa o processo e o caminho completo. A classificação e as referências extraídas permanecem disponíveis. |

### Vencedores e abstenções

| Família | Processo | `document_id` | Score |
| --- | --- | --- | ---: |
| PT | `60092.000208/2017-25` | `6256890` | 964 |
| PT | `60093.000587/2017-43` | `6872406` | 968 |
| ACT | `08650.063489/2021-11` | `7366509` | 323 |
| ACT | `60090.000269/2020-16` | `5123692` | 324 |
| ACT | `60090.000445/2023-54` | `7384212` | 324 |
| ACT | `60090.000572/2024-34` | `8661398` | 323 |
| ACT | `60090.000590/2026-88` | `10342276` | 324 |
| ACT | `60093.000125/2020-21` | `2966550` | 328 |
| ACT | `60093.000183/2021-36` | `7034184` | 322 |
| TED V2 | `60090.000165/2024-27` | `8080147` | 3 |
| TED V2 | `60090.000567/2022-60` | `6254200` | 3 |
| TED V2 | `60090.000777/2021-77` | `4962706` | 3 |
| TED V2 | `60092.000087/2026-11` | `10143988` | 3 |
| TED V2 | `60092.000266/2020-54` | `3554312` | 2 |
| TED V2 | `60092.000353/2023-54` | `8090246` | 3 |
| TED V2 | `60093.000180/2022-83` | `6965090` | 3 |

- O formulário TED de `60090.000453/2017-52` (`attachment:364767`, documento `935996`) é o oitavo registro legado. Possui conteúdo capturado e aprovação legada, com evidência insuficiente para confirmar a estrutura de instrumento definitivo no V2. A decisão permanece sem vencedor, com `ted.content.insufficient_instrument_structure`, `document_gold.ineligible.function` e `canonical.unresolved.no_candidate`. O consumidor V2 recusa a junção Gold para esse registro.
- Os planos de `60090.000840/2025-07` (`attachment:4663375`) e `60090.001286/2024-96` (`attachment:4638138`) permanecem `ted.work_plan`, com decisão Gold bloqueada e fora do CSV Gold. Os dados do plano permanecem nos diagnósticos e no sidecar para eventual complementação conforme a política existente.
- A linha histórica da ata `document:692804` em `60090.000453/2017-52` aponta para um arquivo cujo conteúdo pertence ao anexo `364767`. A referência física resolve, e a divergência de identidade impede sua entrada na disputa. A evidência original da ata está indisponível nesse caminho.
- A página de navegação anteriormente publicada como Nota Técnica de `08650.063489/2021-11` continua excluída do CSV e do sidecar administrativo. A captura preserva a referência de origem e o replay individual registra `NAVIGATION_PAGE` e `BLOCKED`.

## Invariantes e correções

1. **Extração e elegibilidade.** O replay individual bloqueou 14 capturas de interface, sendo dez PT, três ACT e uma administrativa. A auditoria reproduziu entradas fora dessa amostra que ainda conseguiam publicar. PT e ACT aceitavam texto com aparência documental sob URL de interface ou com falha de extração explícita. TED e administrativos podiam confiar no Gold antigo diante de conteúdo vazio ou falha explícita. O TED também aceitava a captura de interface no V2 quando o texto acionava o classificador instrumental. Os quatro exportadores passaram a usar a validação compartilhada de conteúdo e de falha persistida. Os testes exercitam os caminhos por conteúdo válido, URL de interface, tabela vazia e falha explícita. Capturas e estados originais servem como evidência. O gate do TED aplica a validação também ao avaliar o sidecar.
2. **Identidade e evidência.** A auditoria confirmou que os 22 replays individuais administrativos montavam a decisão e as evidências com a URL vista pelo normalizador, depois gravavam no registro a identidade conservadora do backfill. Havia conflito entre duas URLs de origem, com IDs documentais preservados. A correção passa ao adaptador administrativo a mesma identidade e aquisição usadas pelo replay. As 22 decisões e suas evidências agora conferem com o registro. Os caminhos portáveis e os conflitos de URL continuam disponíveis. O backfill conserva a abstenção em conflitos de identidade e não infere chaves de títulos, nomes de arquivo ou número de processo.
3. **Decisões nos contratos.** Os dois PTs Gold chegavam ao sidecar com estado canônico e de publicação `NOT_EVALUATED`, pois o adaptador genérico desconhece a decisão do CSV. O adaptador PT propaga a seleção, classificação e publicação já confirmadas no exportador. PT e ACT também descartavam a aquisição persistida no caminho do sidecar. Os dois registros PT e os 18 registros ACT passaram a carregar os estados originais. O replay individual continua reavaliando a adequação de conteúdo independentemente da observação histórica de aquisição. No TED, o consumidor lê o estado publicado da decisão `document_gold_decision`, cujo contrato é distinto do estado de classificação e canonicidade de `semantic_state`.
4. **Isolamento, repetições e abstenção.** O seletor opera por processo em cada família. Os testes cobrem o mesmo identificador em processos distintos, a coexistência do mesmo número nos namespaces de documento e anexo, identidades ausentes, duplicidades e ordem invertida. Repetições elegíveis não disputam contra si próprias. O alias ACT da captura `8661398` não conta como candidato extra. Um concorrente PT de score 917 permanece em Silver no processo do vencedor de 968. Os testes confirmam pisos e margens inclusivos, empate sem desempate por ID e abstenção quando o melhor candidato não atinge o piso ou a margem. O replay confirmou cardinalidade por processo em PT, ACT e TED V2. A publicação administrativa opera por documento.
5. **Classificação e rastreabilidade.** Os sete ACTs instrumentais e sete TEDs instrumentais mantiveram classe, elegibilidade e score apesar das referências a outros documentos. Extratos, minutas, planos, anexos sem afinidade e capturas inadequadas permaneceram fora da seleção correspondente. Os vencedores conservaram os IDs e as referências locais. Os consumidores foram conferidos com os caminhos dos artefatos gerados em cópia realocada e com o pareamento Gold TED e administrativo.

## Replay e testes offline

Foram executados dois replays completos em diretórios independentes, com inversão dos candidatos no PT e no ACT e das linhas de entrada no TED e nos administrativos. Ambos processaram 88 snapshots com zero falhas. Quatro JSONs auxiliares ficaram sem família documental. Após normalizar caminhos e ignorar somente a ordem de linhas e de registros nos artefatos tabulares, os 131 artefatos da árvore e os 88 registros individuais coincidiram entre as execuções. As listas internas de evidência e de decisões foram comparadas em sua ordem original. A comparação com a Etapa 3.2 preservou os CSVs e as decisões de seleção. As alterações de conteúdo se limitaram aos estados V2 de PT, à aquisição V2 de PT e ACT e ao alinhamento da identidade nos 22 replays administrativos individuais.

O validador de publicação conferiu 655 referências com zero quebras após realocação, zero divergência de hash de destino e zero mudança de decisão entre referências absolutas e relativas. A cópia converteu as referências históricas absolutas em caminhos portáveis. Os 121 arquivos da baseline original conferiram por SHA-256 com o inventário da Etapa 3.1. Os snapshots utilizados como evidência conservaram seus hashes nas cópias após a exportação.

| Execução | Testes | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Referência reproduzida após o commit 3.2 | 765 | 755 | 6 | 4 | 0 |
| Etapa 3.3, foco e regressão proporcional | 149 | 149 | 0 | 0 | 0 |
| Etapa 3.3, suíte completa | 767 | 757 | 6 | 4 | 0 |

As quatro falhas coincidem nominalmente com a referência e mantêm as mesmas asserções observadas.

| Teste | Resultado observado |
| --- | --- |
| `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2` | A fixture histórica espera nove sentinelas, ausentes na baseline atual. |
| `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline` | As métricas legadas da rodada diferem do golden master histórico. |
| `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts` | A rodada atual tem 22 conflitos. A asserção espera 21. |
| `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization` | A caracterização espera um processo com múltiplas marcações Gold de PT. A baseline conta zero. |

A primeira execução restrita encontrou erros de ACL em diretórios temporários do Windows. Uma execução intermediária encontrou um erro transitório de permissão em `os.replace` no teste de publicação. A regressão proporcional e a suíte completa final foram repetidas sequencialmente e o erro não se repetiu. `git diff --check` e os sete testes de higiene de segredos passaram.

```powershell
$env:OFFLINE_ONLY = 'true'
$env:DEBUG = 'false'
$env:PYTHONPATH = 'backend;.'
.venv/Scripts/python.exe -m unittest tests.test_run_publication tests.test_document_extraction_integrity tests.test_pt_canonical_identity tests.test_act_canonical_selection tests.test_ted_canonical_selection tests.test_canonical_selection tests.test_historical_backfill tests.test_offline_reprocessor tests.test_artifact_references tests.test_administrativo_provenance tests.test_pt_provenance tests.test_act_provenance tests.test_ted_provenance tests.test_secret_hygiene -q
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe _tmp_etapa_3_3/replay.py verified
.venv/Scripts/python.exe _tmp_etapa_3_3/verify.py verified
$env:V2_DUAL_WRITE = 'true'
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_etapa_3_3/references_verified
git diff --check
```

Os replays, inventários intermediários e logs locais estão em `_tmp_etapa_3_3/`, ignorado pelo Git. Para repetir os comandos locais, use um identificador novo nos dois scripts de replay e um diretório novo para o validador de referências. O teste de caminhos relativos passou a usar conteúdo sintético válido para medir a portabilidade sem depender da publicação de uma captura vazia. As alterações de produção se concentram em `common.py`, nos quatro normalizadores e em `offline_reprocessor.py`.

## Inventário para a Etapa 4

O inventário usa os vencedores e as publicações da tabela, com consulta aos diagnósticos e às capturas locais. Os dois planos TED aparecem apenas como evidência relacionada. Uma lacuna do CSV pode corresponder a conteúdo existente, a um campo esperado em outro documento ou a evidência insuficiente na captura.

| Família e processo | Campo e valor extraído | Evidência capturada e causa | Impacto e dependência |
| --- | --- | --- | --- |
| TED `60090.000453/2017-52` | `valor_global = 1.00` | O texto do PDF coloca `R$ 1,00` no rótulo da escala do cronograma. O diagnóstico `ted.money.brl` usou o texto abrangente e capturou a escala. O mesmo bloco degradado contém `3.587.600,00`, que requer adjudicação do rótulo e do vínculo ao valor global. | Impacta totalizações legadas. Identificar a seção e verificar a leitura do quadro antes de aceitar um total. O V2 mantém a abstenção. |
| TED `60090.000453/2017-52` | Número, ano, objeto, unidades, assinatura e vigências vazios. `cronograma_desembolso` textual. | PDF textual sem tabelas estruturadas. Há quadro de cadastro com códigos e campos rotulados, bloco de desembolso e cláusula de vigência a partir da assinatura. O conteúdo disponível não comprova número definitivo nem data de assinatura. O texto tem datas normativas, sem prova de que sejam datas do documento. Os trechos de objeto e cadastro precisam de conferência por causa da degradação. | Recuperar limites de seções e associação entre rótulo e valor antes de normalizar campos. A vigência calculada depende de uma âncora comprovada. A assinatura pode continuar indeterminada com a evidência atual. |
| TED `60092.000266/2020-54` | `numero_ted` e `ano_ted` vazios | O cabeçalho contém `12/CENSIPAM/2020`. A forma composta está visível na captura e não foi interpretada pelos diagnósticos de número e ano. | Afeta identificação de negócio e completude. Preservar o identificador bruto junto da projeção de número e ano. O score observado segue 2. |
| TED `60092.000087/2026-11` | `1/2026` | Cabeçalho do documento declara `1/2026`, enquanto o rótulo da árvore indica `2`. O valor extraído coincide com o cabeçalho. | Divergência de fonte para verificar na política de número e ano. A chave documental tem o próprio ID. |
| TED `60090.000165/2024-27` | `unidade_descentralizada = 410003/00001` | O diagnóstico `ted.unit.ug_name.inline` retornou apenas o código e perdeu o nome. O quadro cadastral capturado contém o bloco da unidade descentralizada e o texto associado à UG, incluindo a coordenação indicada no quadro. | O nome institucional fica indistinguível do identificador de unidade gestora. Desambiguar papel, órgão, unidade e UG com a estrutura da tabela antes de consolidar. |
| TED `60090.000165/2024-27`, `60092.000353/2023-54`, `60093.000180/2022-83`, `60090.000567/2022-60` e `60092.000087/2026-11` | `plano_aplicacao`, `cronograma_desembolso`, `metas` e `prestacao_contas` vazios | As capturas têm respectivamente 18, 17, 18, 18 e quatro tabelas. A extração já aproveita quadros cadastrais e valores em parte da amostra. Há cláusulas de obrigações sobre prestação de contas. A presença de cronogramas e metas completos no instrumento deve ser verificada, pois podem estar em plano relacionado. | Mapear cabeçalhos e linhas das tabelas já disponíveis e distinguir um quadro presente de referência a anexo. Complementação exige política de campo e vínculo confirmado ao instrumento. |
| TED `60090.000777/2021-77` e `60092.000266/2020-54` | `metas` vazias nos dois. INPE também sem `cronograma_desembolso` e `prestacao_contas`. | Cada captura tem 19 tabelas. O INPE registra valores distribuídos por exercício, o que fornece um ponto de verificação para o cronograma. A presença de metas próprias no instrumento permanece em aberto. | Distinguir distribuição financeira, cronograma de desembolso e metas vinculadas. Conferir cada célula antes de reutilizá-la. |
| TED `60090.000777/2021-77` e `60092.000266/2020-54` | INPE `01/11/2021–31/10/2023`, UFPA `01/12/2020–31/12/2022` | Capturas têm períodos expressos em mês/ano. Os diagnósticos registram divergência com as datas calculadas a partir das assinaturas, respectivamente `23/11/2021–22/11/2023` e `23/12/2020–22/12/2022`. | Afeta recortes no início e no fim da vigência. Revisar hierarquia da cláusula, assinatura e precisão temporal antes de revisar o cálculo e sua proveniência. |
| TED `60090.000165/2024-27`, `60092.000353/2023-54`, `60093.000180/2022-83` e `60090.000567/2022-60` | Períodos `01/05/2024–31/01/2029`, `01/05/2024–30/04/2029`, `01/03/2023–31/08/2025` e `01/09/2022–31/08/2025` | As evidências de origem registram mês/ano. Os limites do mês aparecem como datas com dia no CSV. | Preservar precisão mensal junto dos limites calculados para evitar interpretação de dia explicitamente pactuado. |
| TED `60092.000353/2023-54` e `60090.000777/2021-77` | Assinatura selecionada `17/05/2024` e `23/11/2021` | As capturas registram, respectivamente, `16/05` e `17/05/2024`, e `22/11` e `23/11/2021`. A lista normalizada retém as duas datas em cada caso. | Assinatura escolhida alimenta regras temporais. Conferir qual ato ancora a vigência e manter a origem de cada data. |
| PT `60093.000587/2017-43` (`6872406`) | Prazo `01/01/2023–31/01/2028`, assinatura `19/01/2023` | O prazo de origem contém `01/2023` e `01/2028`. O registro contém assinaturas em `13/01/2023` e `19/01/2023`. A origem do período é `direct_label`. | Distinguir datas representativas do mês e assinaturas efetivas. Revisar a precisão antes de mudar cálculo ou ordenação. |
| PT `60092.000208/2017-25` (`6256890`) | Prazo `25/10/2022–24/10/2027`, assinatura `22/09/2022` | Rótulo direto tem dia, mês e ano. A captura registra também `14/09/2022`. Os dois PTs publicados têm quatro tabelas cada. | Serve de controle para preservar granularidade diária e data adjudicada. Usar os quadros já capturados para verificar a estrutura de metas e ações. |
| ACT `08650.063489/2021-11` e `60093.000183/2021-36` | `data_publicacao` vazia no legado. V2 registra `04/09/2023` e `08/05/2023`. A vigência de PRF fica vazia no legado e é `04/09/2023–03/09/2026` no V2. | O extrato do mesmo processo fornece a publicação. A cláusula do ACT PRF determina três anos a partir da publicação. Para o ACT de `60093.000183/2021-36`, o período já estava presente no legado. | Preservar fonte do extrato e regra de complementação. Revisar proveniência antes de ajustar campos derivados ou consumidores. |
| ACT `60090.000445/2023-54` e `60093.000125/2020-21` | `data_publicacao`, `vigencia_inicio` e `vigencia_fim` vazias. V2 com vigência `UNRESOLVED`. | Cláusulas capturadas indicam três e cinco anos, respectivamente, a partir da publicação. As assinaturas `11/08/2023` e `27/07/2020` constam dos registros. A data de publicação autorizada está ausente da evidência utilizada. | A duração é recuperável. Resolver a âncora de publicação e sua fonte antes de derivar início e fim. |
| Administrativos `60090.000269/2020-16`, `60093.000125/2020-21` e `60090.000615/2022-10` | `data` legado `31/05/1989`, `05/01/2011` e `24/08/2022`. V2 `20/09/2021`, `08/06/2020` e `26/07/2022`. | A extração legada retém a primeira data textual. O V2 usa contexto documental. As assinaturas são campos próprios e registram, respectivamente, `04/10/2021`, `09/06/2020` e `27/07/2022`. | Afeta data documental em consumidores legados. Validar papéis e autoridade de cada data antes de alterar o contrato. |
| Administrativos `60092.000220/2021-16`, `60092.000322/2022-12`, `60090.000656/2025-59`, `60090.000811/2026-18` e `60090.000590/2026-88` | `data` legado `29/12/2008`, `31/07/2014`, `10/02/1994`, `28/05/2021` e `16/05/2023`. V2 `UNRESOLVED`. | O texto contém essas datas e as assinaturas registradas são posteriores. O V2 não confirmou uma data própria do documento. A hipótese de citação histórica precisa de conferência individual. | Evitar atribuir data de referência ao documento. Adjudicar a função das datas antes da consolidação. |
| Administrativo `60000.006323/2025-03` | `data` legado `08/10/2025`, assinatura `10/10/2025`, V2 `CONFLICT` | O V2 encontrou candidatos contextuais conflitantes. A presença de uma data assinada não resolve automaticamente o papel das datas no texto. | Preservar conflito até a revisão contextual. |
| Administrativos `60093.000587/2017-43`, `60092.000208/2017-25`, `60090.001049/2022-63`, `60093.000183/2021-36`, `60090.001126/2022-85`, `60090.000445/2023-54`, `60090.000572/2024-34`, `60090.001132/2024-02`, `60090.001292/2025-24` e `60090.001393/2025-03` | `data` V2 sem valor e `UNRESOLVED`. O legado retém, na ordem dos processos, `15/12/2017`, `22/06/2017`, `14/04/2023`, `22/12/2022`, `07/06/2023`, `18/05/2023`, `05/09/2024`, `14/10/2026`, `24/07/2026` e `08/05/2025`. | As capturas têm datas textuais e datas de assinatura. A primeira data textual coincide com a assinatura em alguns casos. Isso deixa em aberto se a data também exerce o papel de emissão. | Conferir as evidências de cabeçalho e assinatura antes de considerar a lacuna como ausência de data documental. |
| Administrativos `60090.000615/2022-10` e `60093.000183/2021-36` | `prazo` sem valor V2, estado `UNRESOLVED` | O estado sinaliza ausência de resolução. A presença de um prazo acionável no documento exige verificação dos trechos de solicitação. Em notas e despachos, origem e destino podem estar `NOT_APPLICABLE`. Em memorandos e ofícios, a política também admite `EXPECTED_ELSEWHERE`. | Revisar em conjunto ação, unidade destinatária e prazo. Campos inaplicáveis e campos esperados em outra fonte não constituem falha de captura. |

A validação se limita às capturas e aos inventários disponíveis. A validade formal das assinaturas e o teor dos documentos sem snapshot exigem evidência adicional. O formulário de 2017, a origem e a precisão das vigências, os valores monetários, os campos administrativos e as diferenças de consolidação seguem como pendências. A execução foi exclusivamente offline. A Etapa 4 fica reservada para revisão posterior.

Commit independente sugerido `fix(normalizacao): alinhar extracao e contratos da selecao canonica`.
