# Etapa 3.1 — Classificação e seleção canônica de ACTs

**Status VALIDATED.** A revisão humana aprovou a Etapa 3.1 para prosseguimento em 07/12/2026. A implementação foi revisada e confirmada no commit independente `f7ef1b3de27def65cb026ac038961685f49eded0`. A Etapa 2 foi aprovada em 07/12/2026 e preservada no commit `aee05e977bf122d5b344c232eb640ea1f0a8f42f` (`fix(extracao): validar conteudo documental e preservar diagnosticos de aquisicao`).

## Diagnóstico

A rodada de 01/12/2026 registrou 63 descobertas ACT em `act_candidate_discoveries_latest.csv` e `act_candidate_inventory_latest.csv`. Dos 20 candidatos elegíveis para abertura, 18 têm snapshot de candidato. O 19º snapshot ACT é o alias Gold de `document:8661398`. O conteúdo do snapshot e a identidade tipada coincidem com o arquivo do candidato. A seleção compete entre os 18 arquivos de `candidates/`.

Os 43 descartes antes da abertura abrangem 14 processos. Os títulos acionam marcadores como minuta (17), anexo (16), extrato (9), e-mail (6), publicação (5), termo aditivo (2), adesão (2), documentação (2) e planilha (1). Um título pode acionar mais de um marcador. Os scores de árvore vão de −599 a 91. Título, termos e score explicam a triagem registrada e deixam indeterminado o conteúdo desses documentos. Os outros dois candidatos sem snapshot, protocolos 5720212 em `60093.000183/2021-36` e 7592398 em `60090.000572/2024-34`, tinham score de árvore 131. A Etapa 2 correlacionou ambas as tentativas com uma página de pesquisa. Nos dois processos, a captura de outro candidato forneceu o ACT avaliado.

A comparação combinou `act_classificacao_latest.csv`, os 306 registros de `act_field_diagnostics_latest.csv`, os relatórios `act_shadow_comparison_latest.csv` e `.json`, os candidatos e o alias. A avaliação conferiu o título de árvore, o cabeçalho do texto, o papel do trecho no preâmbulo ou na cláusula, os marcadores de assinatura e a posição dos números de processo. Campos extraídos serviram como evidência complementar.

- O score oficial aplicava −180 por ocorrência de um marcador na abertura ou no rótulo, mesmo depois de validar a classe e a afinidade. Nos seis ACTs válidos abaixo do limiar, portarias qualificam representantes ou dão fundamento legal, planos de trabalho integram o acordo, publicação determina prazo de gestão e aditivo regulamenta alteração futura.
- A classificação compartilhada examinava termos isolados nos primeiros 350 caracteres junto com os rótulos. Uma referência curta de um ACT podia assumir o papel do cabeçalho. O teste sintético demonstra isso com um Plano de Trabalho citado antes da primeira cláusula.
- O diagnóstico de afinidade buscava rótulos numa janela em torno de cada número de processo. O teste sintético confirma que uma citação no preâmbulo podia herdar o rótulo de origem de um número vizinho. A mesma heurística tratava o número citado cedo no texto como prova de vínculo.
- O shadow V1 ranqueava dois anexos com classe `act_final` que falhavam na validação de afinidade do processo anfitrião. Os anexos `4828525` e `4748821` foram propostas indevidas como documentos canônicos para os processos em que foram capturados.

## Avaliação individual

**Códigos da tabela.** V é `valid_for_requested_type`, R é `related_but_not_requested` e X é `rejected_snapshot`. V indica elegibilidade semântica e tipada para disputar a seleção nesta amostra. R e X ficam inelegíveis. As classes e os status de validação da tabela são iguais antes e depois. Os dois relatórios capturados como páginas de interface já eram bloqueados no replay de extração da Etapa 2.

**Decomposição do score oficial.** Nos sete ACTs válidos, B = 320 pontos. São 140 pelo ACT técnico na abertura, 60 pelo rótulo de ACT técnico, 60 pela fórmula contratual, 20 pela fórmula de finalidade, 20 pelo número do acordo, 10 pelo objeto e 10 pela contraparte. A coluna de regras mostra B, os pontos por extensão do texto e os descontos. P, T, U e A representam descontos de 180 pontos por portaria, plano de trabalho, publicação e termo aditivo, respectivamente. Eles passam a zero nos casos indicados. O limiar efetivo foi 0 e a margem mínima foi 1 em todos os processos, antes e depois. Nenhum processo teve dois candidatos elegíveis. A margem para o segundo colocado ficou sem valor e a distância ao limiar corresponde ao próprio score.

| Processo | Identidade canônica e título da árvore | Classe / validação | Evidência documental e motivo da decisão | Regras e score antes → depois | Publicação antes → depois |
| --- | --- | --- | --- | --- | --- |
| 08650.063489/2021-11 | `document:7366509` · Acordo de Cooperação Técnica 2 PRF (6451163) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. A portaria qualifica representantes, o plano integra o acordo e a publicação ancora o prazo de designação da gestão. | B + 3 − P − T − U. −217 → 323 | Silver, abaixo do limiar → Gold |
| 08650.063489/2021-11 | `attachment:3569586` · Acordo de Cooperação Técnica nº 2/2023 DOU nº 169 (6541115) | `extrato` / R | Resumo de publicação com cabeçalho de extrato e referência ao instrumento. O número compatível serve à relação documental. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60090.000269/2020-16 | `document:5123692` · Acordo de Cooperação Técnica 1/2021 (4433322) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. Portarias qualificam representantes e o plano está incorporado ao instrumento. O texto cita outro processo no preâmbulo. | B + 4 − P − T. −36 → 324 | Silver, abaixo do limiar → Gold |
| 60090.000445/2023-54 | `document:7384212` · Acordo de Cooperação Técnica 3 (6467241) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. A portaria é de nomeação, o plano integra o objeto e a menção a termo aditivo descreve hipótese de alteração. | B + 4 − P − T − A. −216 → 324 | Silver, abaixo do limiar → Gold |
| 60090.000445/2023-54 | `attachment:3524751` · Acordo de Cooperação Técnica e PT - Alterado (6465063) | `minuta` / R | Cláusulas e referência ao processo. O cabeçalho declara minuta e apresenta numeração provisória, sem assinaturas eletrônicas na captura. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60090.000572/2024-34 | `document:8661398` · Acordo de Cooperação Técnica 3 (7628731) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. As portarias são de nomeação e de fundamentação normativa. | B + 3 − P. 143 → 323 | Gold → Gold |
| 60090.000590/2026-88 | `document:10342276` · Acordo de Cooperação Técnica nº 1/2026 CENSIPAM/SECC (9168171) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. As portarias qualificam e fundamentam a atuação das partes. O plano estabelece diretrizes e obrigações. | B + 4 − P − T. −36 → 324 | Silver, abaixo do limiar → Gold |
| 60090.000615/2022-10 | `attachment:2852106` · Outros ACORDO DE COOPERAÇÃO TÉCNICA Nº 109/2022. (5301158) | `act_final` / R | Instrumento com cláusulas e assinaturas. Falta marcador institucional interno e o rodapé indica origem externa. | 140 + 60 + 60 + 20 do número + 10 do objeto + 4 de extensão − 500 da validação − 400 do contexto interno − 180 de portaria = −786 → −786 | Silver → Silver |
| 60090.000702/2025-10 | `attachment:4828525` · Acordo de Cooperação Técnica INPE/CENSIPAM - assinado (8576749) | `act_final` / R | Instrumento assinado, com objeto e partes. O cabeçalho e o rodapé de autenticação apontam NUPs externos distintos. A juntada demonstra relação com o anfitrião e a origem ficou ambígua. | 140 + 60 + 60 + 10 de assinado + 10 do objeto + 10 da contraparte + 3 de extensão − 500 da validação − 25 da referência externa − 2 × 180 de P e T = −592 → −592 | Silver → Silver |
| 60090.001292/2025-24 | `attachment:4748821` · Acordo de Cooperação Técnica MB e Censipam (8450424) | `act_final` / R | Instrumento com cláusulas e partes. O NUP citado no preâmbulo e a juntada indicam relação documental. Falta evidência forte de vínculo canônico com o anfitrião. | B + 2 − 500 da validação − 25 da referência externa − 2 × 180 de P e T = −563 → −563 | Silver → Silver |
| 60092.000220/2021-16 | `attachment:2133034` · Acordo de Cooperação Técnica - S/N (4021566) | `email_outro` / X | Captura com estrutura contratual e sinais que acionam a heurística de mensagem. Falta confirmação de vínculo com o anfitrião. É um caso para revisão de classificação em Silver. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60093.000125/2020-21 | `document:2966550` · Acordo de Cooperação Técnica 09/2020 (2522082) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. A portaria comprova nomeação e o plano está previsto em cláusula própria. | B + 8 − P − T. −32 → 328 | Silver, abaixo do limiar → Gold |
| 60093.000125/2020-21 | Sem chave tipada · Relatório 45 ACT - SEDAM (8296730) | `email_outro` / X | O título sugere relatório. A captura contém apenas aviso de navegação e o replay a bloqueia como `NAVIGATION_PAGE`. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60093.000125/2020-21 | Sem chave tipada · Relatório 50 ACT - SEDAM (8379169) | `email_outro` / X | O título sugere relatório. A captura contém apenas aviso de navegação e o replay a bloqueia como `NAVIGATION_PAGE`. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60093.000125/2020-21 | `document:3016478` · Portaria dos Gestores Titular e Substituto ACT 09/2020 (2566040) | `stub` / X | O título sugere portaria de gestão. A captura contém apenas placeholder do visualizador e o replay a bloqueia como `LOADING_PLACEHOLDER`. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60093.000183/2021-36 | `document:7034184` · Acordo de Cooperação Técnica 1/2023 (6150021) | `act_final` / V | Cabeçalho próprio, processo confirmado, cláusulas e assinaturas. A portaria qualifica representante e a cláusula do plano declara o anexo integrante. | B + 2 − P − T. −38 → 322 | Silver, abaixo do limiar → Gold |
| 60093.000183/2021-36 | `attachment:3404329` · Acordo de Cooperação Técnica nº 1/2023 DOU nº 86 (6258820) | `extrato` / R | Cabeçalho de extrato, com dados resumidos de publicação e referência ao ACT principal. | Classe inelegível, −1000 → −1000 | Silver → Silver |
| 60093.000183/2021-36 | `attachment:3338751` · Acordo de Cooperação Técnica e PT - Alterado (6143708) | `plano_trabalho` / R | O cabeçalho declara plano de trabalho e é seguido de dados cadastrais e planejamento. Há referência ao processo e ao acordo. | Classe inelegível, −1000 → −1000 | Silver → Silver |

## Implementação e comparação em shadow

O normalizador ACT confere cabeçalho declarativo, fórmula contratual e primeira cláusula para interpretar referências da abertura. Cabeçalhos e rótulos que declaram outra função continuam barrando a promoção, inclusive com cópia de cláusulas do ACT. Os descontos por rótulo e por abertura ambígua continuam vigentes. O score oficial e sua decomposição no shadow usam a mesma função. A revisão de identidade entra na normalização, após a aquisição. A classificação que controla o laço de busca e captura do Selenium segue as regras da Etapa 2.

A afinidade revisada vincula cada número ao próprio rótulo local. Cabeçalho institucional, rodapé de autenticação e metadados independentes podem confirmar origem. Citações no preâmbulo ou no corpo continuam disponíveis como referências. Origens conflitantes continuam levando à abstenção. Os dois extratos passam de afinidade forte para ambígua por ausência de um rótulo local de origem aceito. O anexo INPE/CENSIPAM passa de relacionado para ambíguo pela divergência formal descrita na tabela. Os três permanecem inelegíveis.

Na primeira comparação, o shadow foi executado em cópias dos artefatos **antes** do exportador Gold e preservou, por hash, o CSV e o alias Gold de entrada. Sua margem experimental permaneceu em 20 pontos. O shadow V1 propunha nove vencedores em 23 processos, incluindo o vencedor existente, os seis acordos recuperáveis e dois anexos sem vínculo canônico suficiente. O V2 exige validação semântica e processual ao ranquear. Manteve `8661398` com 565 pontos na escala shadow e propôs `7366509` (550), `5123692` (566), `7384212` (566), `10342276` (566), `2966550` (567) e `7034184` (565). As propostas anteriores de `4828525` (355) e `4748821` (300) foram bloqueadas, elevando de 14 para 16 as abstenções. Os pesos do experimento e o seletor oficial foram preservados.

O replay oficial em cópia independente confirmou **1 → 7 ACTs Gold**, com os mesmos seis novos vencedores e `document:8661398` preservado. Os 11 candidatos inelegíveis permaneceram em Silver. A validação da seleção manteve a chave `document:` ou `attachment:` de cada candidato. Os dois registros sem chave tipada continuam identificáveis pelo arquivo e pelo protocolo da árvore.

Ao selecionar os novos ACTs, a consolidação V2 existente passou a avaliar publicação ou vigência de quatro deles. O extrato do mesmo processo forneceu a evidência de publicação para `7366509` e `7034184`. A regra vigente também derivou datas de vigência para `7366509` e registrou a vigência como `UNRESOLVED` para `7384212` e `2966550`. A revisão preservou as regras de extração, de complementação de vigências e de consolidação do dashboard.

## Validação offline e revisão

| Suíte | Executados | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Etapa 2 aprovada | 753 | 743 | 6 | 4 | 0 |
| Etapa 3.1 | 760 | 750 | 6 | 4 | 0 |
| Foco em ACT e integridade da extração | 83 | 83 | 0 | 0 | 0 |

As quatro falhas preexistentes conferem nominalmente nas duas execuções.

1. `test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`
2. `test_legacy_metrics_match_explicit_golden_master_offline`
3. `test_approved_precedence_adjudicates_all_21_baseline_conflicts`
4. `test_real_round_shared_counts_match_characterization`

Os casos sintéticos cobrem portaria, plano de trabalho, publicação e aditivo citados por ACT, referência a outro processo, portaria e plano que reproduzem um ACT, minuta, extrato, aditivo, adesão, documento administrativo, evidências conflitantes e bloqueio no shadow. Os testes de seleção conferem empate, piso, margem, abstenção e identidades tipadas. A regressão da Etapa 2 confirma o bloqueio de capturas de interface e preservação da evidência. As duas suítes completas usaram o acesso normal aos temporários do Windows, pois o sandbox restrito introduz falhas de ACL.

```powershell
$env:OFFLINE_ONLY = 'true'
$env:DEBUG = 'false'
$env:PYTHONPATH = 'backend;.'
.venv/Scripts/python.exe -m unittest tests.test_act_normalizer tests.test_act_process_affinity tests.test_act_shadow_scoring tests.test_act_canonical_selection tests.test_document_extraction_integrity -q
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_act_31/references
git diff --check
```

- As cópias reprocessaram **88 snapshots**, com 36 PT, 19 ACT, dez TED e 23 administrativos, sem falhas. Quatro JSONs auxiliares sem família foram identificados antes dos exportadores nos dois lados. Todos os 88 registros conservaram a saída individual, a identidade e a referência de origem. Quatorze capturas de interface continuaram bloqueadas, incluindo os três ACTs da tabela.
- O validador conferiu **655 referências** após a conversão e realocação das cópias, com zero referências quebradas e zero divergências de hash de destino. Os **121 arquivos da baseline** conservaram o SHA-256 registrado na Etapa 2. Os snapshots de candidatos também conservaram o hash nas duas cópias de replay depois dos exportadores.
- Oito artefatos legados e V2 de PT, TED e administrativos coincidiram após normalização dos caminhos. Foram preservados dois PTs Gold, dez TEDs legados, zero vencedores TED V2 e 22 administrativos publicados.
- O diff está restrito ao normalizador ACT, ao diagnóstico de afinidade, ao shadow, aos testes sintéticos relacionados e a este relatório. A revisão cobriu as chamadas da aquisição, o seletor e os adaptadores V2. A navegação do Selenium, a descoberta dos candidatos e as demais famílias mantiveram o código e os contratos existentes. A execução usou os arquivos locais em modo offline.

## Limites e pendências

O inventário sem captura permite avaliar os títulos e a triagem, com conteúdo indeterminado. A avaliação dos seis ACTs recuperados se limita às evidências disponíveis na rodada observada. A taxa de erro em outras rodadas e a verificação de assinaturas em sistema externo ficam em aberto. O anexo S/N tem forma contratual e sinais de mensagem que merecem revisão, com vínculo ao processo anfitrião ainda insuficiente. O tratamento da proveniência das vigências continua pendente. Os diagnósticos e saídas comparativas estão em `_tmp_act_31/`, ignorado pelo Git.

Commit independente confirmado `fix(act): distinguir identidade documental de referencias na selecao canonica`.
