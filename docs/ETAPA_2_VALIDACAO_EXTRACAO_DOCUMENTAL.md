# Etapa 2 — Validação e integridade da extração documental

**Status VALIDATED, aprovada em revisão humana em 07/12/2026.** A etapa 1.3 estava preservada no commit independente `077c0bf`. A análise usou o JSONL local da rodada `20261201T073301-40601a4ca847`, de 01/12/2026, os CSVs de status e cópias dos snapshots. As linhas abaixo usam a numeração física do JSONL, começando em 1.

## Correlação das páginas de pesquisa

As 11 linhas registram o mesmo aviso, “Processo não possui andamentos abertos.”, no frame com ação `arvore_processar_html`. A validação já rejeitou todas como `pagina_de_pesquisa` antes de chamar o handler. Os números entre parênteses são os protocolos exibidos na árvore. A abertura do candidato e a rejeição seguinte são correlacionáveis pelo processo, família e posição no log. Os 11 snapshots completos dessas tentativas estão ausentes da baseline.

| Linha | Processo | Família | Candidato e posição | Resultado final da busca e da publicação |
| ---: | --- | --- | --- | --- |
| 433 | 60090.000453/2017-52 | TED | Outros Termo de Execução Descentralizada (0762464), 2/14 | Outra captura válida na linha 463. TED legado publicado a partir de `attachment:364767`, documento 935996 |
| 446 | 60090.000453/2017-52 | TED | Outros Termo de Execução Descentralizada (0762730), 3/14 | Outra captura válida na linha 463. Mesmo TED legado publicado |
| 618 | 60093.000587/2017-43 | PT | Plano de Trabalho 1 (6003448), 3/7 | Três candidatos válidos na linha 675. Gold `document:6872406` |
| 631 | 60093.000587/2017-43 | PT | Plano de Trabalho 2 (0765845), 4/7 | Três candidatos válidos na linha 675. Mesmo PT Gold |
| 1354 | 60093.000183/2021-36 | PT | Plano de Trabalho 1 (5719570), 1/2 | Um candidato válido na linha 1376. `document:7034370` em Silver |
| 1405 | 60093.000183/2021-36 | ACT | Acordo Censipam e CPRM (5720212), 2/5 | Um candidato válido na linha 1450. `document:7034184` em Silver |
| 1849 | 60090.000572/2024-34 | PT | Plano de Trabalho 1 (7570357), 1/7 | Dois candidatos válidos na linha 1893. Ambos em Silver |
| 1922 | 60090.000572/2024-34 | ACT | Acordo 3/2024 (7592398), 2/5 | Um candidato válido na linha 1932. Gold `document:8661398` |
| 2071 | 60092.000322/2022-12 | Administrativo | Nota Técnica 1 (7770781), 3/26 | Outra captura válida na linha 2085. Gold `document:8866885` |
| 2316 | 60090.000702/2025-10 | PT | Plano de Trabalho (8576761), 2/5 | Três candidatos válidos na linha 2363. Todos em Silver |
| 2563 | 60000.006323/2025-03 | Administrativo | Nota Técnica 23 (8369399), 13/42 | Outra captura válida na linha 2577. Gold `document:9477212` |

## Correlação dos anexos

As oito falhas textuais registram que a rota PDF terminou sem texto utilizável. Os dois RAR registram `application/rar`. Nas dez tentativas, o resultado da captura continuou sendo a mensagem do visualizador, sem tabelas, e foi salvo como evidência Silver com classificação de stub ou de conteúdo insuficiente. Houve recuperação por outro candidato em cinco ocorrências. As outras cinco pertencem à mesma busca de PT, encerrada sem captura válida para aquela família. Nenhum dos dez anexos teve recuperação textual na própria tentativa registrada.

| Linha | Processo | Família | Candidato e posição | Evidência da tentativa | Resultado final |
| ---: | --- | --- | --- | --- | --- |
| 415 | 60090.000453/2017-52 | TED | Ata TED CNPq 2017 (0558673), 1/14 | PDF sem texto, stub do documento 692804. O arquivo por processo recebeu outra captura | TED legado publicado na linha 463, `attachment:364767`, documento 935996 |
| 944 | 60093.000125/2020-21 | ACT | Portaria dos Gestores do ACT 09/2020 (2566040), 5/9 | PDF sem texto. Stub do documento 3016478 preservado | Outro ACT válido, linha 962. `document:2966550` em Silver |
| 1007 | 60090.000692/2021-99 | PT | Plano de Trabalho assinado IFB (4611356), 1/10 | PDF sem texto. Placeholder do documento 5322988 preservado | Busca sem PT válido, linha 1112 |
| 1029 | 60090.000692/2021-99 | PT | Plano de Trabalho Censipam–IFB (4749448), 2/10 | PDF sem texto. Placeholder do documento 5478244 preservado | Busca sem PT válido, linha 1112 |
| 1051 | 60090.000692/2021-99 | PT | Plano de Trabalho Censipam e IFB assinado (4737356), 3/10 | PDF sem texto. Placeholder do documento 5464500 preservado | Busca sem PT válido, linha 1112 |
| 1073 | 60090.000692/2021-99 | PT | Plano de Trabalho sem assinaturas (4625150), 4/10 | PDF sem texto. Placeholder do documento 5338574 preservado | Busca sem PT válido, linha 1112 |
| 1098 | 60090.000692/2021-99 | PT | Outros – Plano de Trabalho (4623028), 8/10 | PDF sem texto. Placeholder do documento 5336174 preservado | Busca sem PT válido, linha 1112 |
| 1994 | 60092.000322/2022-12 | PT | Geral – Plano de Trabalho AMPORT (7796407), 4/9 | RAR de 29.555 bytes. Placeholder do documento 8845665 preservado | Outro PT válido, linha 2032. `document:9017637` em Silver |
| 2016 | 60092.000322/2022-12 | PT | Geral – Plano de Trabalho AMPORT (7905508), 5/9 | RAR de 25.097 bytes. Placeholder do documento 8965392 preservado | Mesmo resultado da linha 2032 |
| 2543 | 60000.006323/2025-03 | Administrativo | Memorando de Entendimentos – Colômbia (9118052), 10/42 | PDF sem texto, stub do documento 10287802. O arquivo por processo recebeu outra captura | Outro administrativo publicado na linha 2577, `document:9477212` |

## Causas e correções

- O extractor marcava a extração HTML como completa mesmo quando o texto restante era o placeholder do visualizador. O retorno vazio do fallback apagava a causa do erro. Os fallbacks agora preservam as causas de falha de leitura, texto indisponível e formato não suportado. Uma extração posterior com texto mantém o estado de sucesso. Se o OCR terminar sem texto, o texto nativo curto é aproveitado. A sequência de fallback e o limiar que aciona OCR são os mesmos.
- A validação agora verifica o conteúdo capturado, inclusive células de tabela, e as ações e assinaturas conhecidas da interface. A validação anterior já impedia a publicação das 11 páginas de pesquisa. Metadados como título do candidato, por si sós, eram capazes de mascarar uma captura vazia. Uma falha ao ler tabelas, acompanhada de texto documental aproveitável, resulta em `CONTENT_PARTIAL`. Texto curto e tabela com células aproveitáveis passam sem limiar novo de tamanho. A classificação por família recebe apenas conteúdo disponível e continua decidindo se ele atende à família pedida.
- As falhas mantêm processo, candidato e IDs observados no contexto. O status usa `extraction_failure` quando a busca termina sem candidato válido após uma falha técnica. A ausência continua sendo registrada quando a busca efetivamente não encontra documento. As evidências rejeitadas com conteúdo têm arquivo próprio e referência rastreável em `rejected_snapshot_path`. O caminho é tratado pelo mecanismo de promoção e realocação de referências. Os normalizadores recebem apenas os caminhos documentais.
- A auditoria encontrou ainda o caso `08650.063489/2021-11` nas linhas 1822–1824. O snapshot administrativo contém somente um aviso de unidade do SEI, com 81 caracteres e nenhuma tabela. O status legado publicou o conteúdo como Nota Técnica 1 (8666725) por `cabecalho_nota_tecnica`. O exportador administrativo agora barra essa entrada pelo conteúdo da captura, sem mudar a regra que classifica uma nota técnica legítima. Esse caso explica a única redução de publicação no replay.
- O reprocessador bloqueia capturas históricas com assinatura comprovada de interface antes da classificação. O V2 preserva a identidade e a referência do snapshot, registra a causa técnica e marca a decisão de publicação como `BLOCKED`. Os dados de origem continuam disponíveis para auditoria.

O log confirma que a janela esperada para alguns candidatos apontava para uma ação de interface. A causa da transição incorreta de contexto e o motivo de cada PDF terminar sem texto permanecem indeterminados. A amostra permite comprovar os resultados observados e a perda do motivo técnico entre fallback e classificação. Ela não permite atribuir cada PDF a defeito do arquivo, renderização, OCR ou dependência local.

## Reprocessamento e integridade

| Família | Snapshots processados | Capturas bloqueadas no replay individual V2 | Documentos publicados antes → depois |
| --- | ---: | ---: | --- |
| PT | 36 | 10, sendo 7 placeholders e 3 páginas de navegação | 2 → 2 |
| ACT | 19 | 3, sendo 1 placeholder e 2 páginas de navegação | 1 → 1 |
| TED | 10 | 0 | 10 → 10 no legado |
| Administrativo | 23 | 1 página de navegação | 23 → 22 |

O replay processou 88 snapshots sem falhas em ambas as versões. O inventário usado no replay completo também continha oito JSONs auxiliares sem família. Os 74 registros individuais com conteúdo aceito produziram saídas iguais. Os 88 mantiveram identidade e referência de origem. As saídas Gold e os sidecars de PT, ACT e TED foram comparados após normalizar as referências entre as cópias. Os 22 administrativos válidos preservaram os registros legados e V2. A diferença administrativa é exclusivamente a exclusão da Nota Técnica acima.

O validador de referências confirmou 655 alvos, zero referências quebradas após a conversão da cópia e zero divergências de hash. Os 121 arquivos originais de `backend/output` mantiveram os hashes SHA-256. O teste de evidência rejeitada exercita o novo campo de referência. A comparação de artefatos e os logs de teste ficaram em `_tmp_extracao_2/`, ignorado pelo Git.

## Testes e revisão

Foram exercitados, com fixtures sintéticas, pesquisa e navegação do SEI, conteúdo vazio e células vazias, placeholders, HTML válido, texto administrativo curto, tabelas, extração parcial, PDF nativo real, OCR, falha de leitura, PDF sem texto, RAR, recuperação em fallback e entre candidatos, preservação da evidência e bloqueio do legado administrativo. A suíte existente cobre também DOCX, as quatro famílias, identidades, referências, contratos e os mecanismos de espera.

| Suíte completa | Executados | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Referência local em `077c0bf` | 743 | 733 | 6 | 4 | 0 |
| Etapa 2 | 753 | 743 | 6 | 4 | 0 |

As quatro falhas conferem pelo nome antes e depois.

1. `test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`
2. `test_legacy_metrics_match_explicit_golden_master_offline`
3. `test_approved_precedence_adjudicates_all_21_baseline_conflicts`
4. `test_real_round_shared_counts_match_characterization`

```powershell
$env:OFFLINE_ONLY='true'
$env:DEBUG='false'
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_extracao_2/references
git diff --check
```

A suíte foi repetida com acesso normal a temporários do Windows. O sandbox restrito introduzia erros de ACL já na execução de referência. O diff cobre extração, status, persistência de evidência, adaptação V2, replay e o bloqueio administrativo comprovado. A revisão conferiu que esperas, frames, janelas, recuperação, abertura de pastas, seleção canônica e consolidação do dashboard seguem as regras anteriores.

## Limites e pendências

- Os 11 snapshots de pesquisa e os placeholders originais das linhas 415 e 2543 estão disponíveis apenas pelas evidências indiretas. Nos dois últimos casos, o arquivo por processo contém a captura válida posterior. Os oito placeholders ainda preservados mostram o conteúdo intermediário. Os bytes originais dos anexos não estavam disponíveis para reproduzir as dez falhas de arquivo.
- A frequência de capturas inadequadas depende de futura coleta autorizada. O replay verifica o tratamento das capturas disponíveis, sem estimar redução das ocorrências históricas.
- O suporte a RAR e o diagnóstico da origem das transições incorretas para o contexto de navegação ficam pendentes.

Commit independente aprovado `fix(extracao): validar conteudo documental e preservar diagnosticos de aquisicao`.
