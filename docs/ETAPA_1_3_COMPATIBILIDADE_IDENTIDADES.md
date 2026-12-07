# Etapa 1.3 — Compatibilidade de identidade entre famílias documentais

**Status IMPLEMENTED.** A etapa 1.2 foi revisada e preservada no commit local
`c335fda`. A etapa 1.3 fica disponível para revisão humana.

## Matriz de compatibilidade

A auditoria usa a coleta de 01/12/2026, rodada `20261201T073301-40601a4ca847`.
Cada contagem corresponde a um snapshot físico. Um snapshot pode ter os dois IDs.
A coluna de documentos internos conta somente quem tem ID de documento e carece do
ID de anexo. Verificável significa que há processo e pelo menos um ID persistido
ou recuperável de parâmetro explícito da URL, segundo o leitor da família.

| Família | Snapshots | Sem `candidate_id` | Com `document_id` | Com `candidate_id` | Documentos internos | Identidades verificáveis | Sem identidade |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| PT | 36 | 26 | 33 | 10 | 23 | 33 | 3 |
| ACT, incluindo o alias canônico | 19 | 11 | 17 | 8 | 9 | 17 | 2 |
| TED | 10 | 7 | 10 | 3 | 7 | 10 | 0 |
| Administrativos | 23 | 22 | 22 | 1 | 21 | 22 | 1 |

Os totais de identidade verificável e ausente são iguais antes e depois na
coleta. A diferença está no uso desses IDs e na recuperação administrativa de
legados que só registraram a URL, exercitada nos testes sintéticos. Os 17
snapshots ACT verificáveis representam 16 chaves distintas.

| Família | Seleção antes | Seleção depois | Dependência de caminho ou ordem | Duplicidades observadas |
| --- | --- | --- | --- | --- |
| PT | `attachment:<id>` ou `document:<id>`, por processo | Mesmo mecanismo da etapa 1.2 | A chave é independente da referência e da ordem | Nenhuma |
| ACT | ID do anexo, com fallback para o basename do JSON | Chave tipada por processo, incluindo documentos internos | O fallback antigo incorporava posição ou rank na árvore. A chave atual usa os IDs persistidos | O candidato `document:8661398` e seu alias representam a mesma evidência. O alias já ficava fora da disputa |
| TED | A identidade V2 preservava ambos os IDs. Só anexos disputavam seleção V2 | A seleção V2 aceita as duas chaves tipadas após os critérios de publicação e função | A chave é independente do caminho. O caminho resolve o snapshot apontado pelo status | O status aponta duas vezes para o TED `attachment:364767`, documento `935996`, no processo 60090.000453/2017-52. As duas linhas foram bloqueadas pelo critério de função |
| Administrativos | Identidade V2 a partir de IDs em `collection`. Sem disputa canônica | Identidade V2 também recupera IDs explícitos da URL legada | O caminho localiza a evidência do campo. O título e a classe não compõem a identidade | Nenhuma |

Não se observou coincidência numérica entre IDs de documento e anexo dentro de
uma família, nem repetição da mesma chave por processo entre famílias. Os testes
forçam IDs iguais nos dois tipos e verificam que concorrem separadamente.

## Defeitos confirmados e correções

- **ACT operacional.** O antigo `_act_canonical_identity` colocava o stem do
  snapshot em `candidate_id` mesmo quando havia um `document_id` válido. O diretório
  sozinho não mudava o stem. Uma mudança de rank, nome de arquivo ou classe no
  sufixo mudava a identidade da mesma evidência. Basenames iguais em diretórios
  diferentes ou iguais a um ID de anexo também poderiam colidir. A seleção usa
  diretamente `_act_document_identity` e a chave tipada. Candidatos que passam
  pelos critérios semânticos só disputam com uma chave verificável e única no
  processo. Repetições ficam em Silver, com motivo explícito, sem fundir linhas
  nem eleger uma cópia pela ordem. O tracking mantém a associação por referência
  exata e usa a chave tipada apenas como fallback quando ela identifica uma única
  linha de auditoria. `canonical_candidate_id` guarda o ID original do anexo.
  `canonical_key` é a coluna adicional para consumidores de auditoria e Gold.
- **Inventário e comparação em modo de diagnóstico do ACT.** O inventário usava
  o primeiro ID encontrado na URL ou o basename e o gravava em `candidate_id`.
  Agora expõe `candidate_id`, `document_id` e `canonical_key` separadamente. A
  indicação de mudança do vencedor compara a chave tipada. As colunas de rótulo
  do candidato selecionado continuam sendo texto de apresentação e têm chaves
  tipadas correspondentes. O replay do relatório encontrou 63 linhas de
  inventário e confirmou os hashes do Gold antes e depois do relatório.
- **TED V2.** `_ted_document_identity` já recuperava documentos internos, mas
  `apply_ted_canonical_selection` exigia anexo. O filtro de identidade, a detecção
  de repetição e a associação do vencedor agora usam a chave tipada. Duplicatas
  elegíveis são excluídas da disputa, ficam `UNRESOLVED` com publicação V2 bloqueada
  e recebem `canonical.ineligible.duplicate_identity`. A função documental, o
  limiar, a margem e o score por qualidade continuam a comandar a seleção.
  O caminho legado de publicação financeira permanece separado.
- **Administrativos V2.** `_admin_identity` ignorava `id_documento` e `id_anexo`
  quando apareciam apenas na URL persistida. Agora reutiliza
  `identity_from_source_url`, com precedência dos IDs explícitos de `collection`.
  A evidência continua apontando para a identidade de origem e para sua localização.
  O teste percorre memorando, ofício, despacho e nota técnica, com documento
  interno e anexo. A família continua sem disputa canônica.
- **Comparador legado/V2.** `publication_comparison` também exigia anexo. A chave
  por família e processo agora distingue documentos internos e anexos, inclusive
  para identificar o vencedor. Assim, dois documentos internos com
  `candidate_id=null` não recebem a mesma decisão por comparação de campos nulos.

## Aquisição, persistência e consumidores

`identity_from_source_url`, `build_document_identity`, a descoberta em árvore
e os handlers persistem separadamente o processo, o documento, o anexo e a URL.
A referência legada `documento` pode conter um número de processo e não define
identidade. A aquisição, a navegação, as esperas e o volume da coleta continuam
regidos pelos componentes existentes.

`_pt_document_identity`, `_act_document_identity` e `_ted_document_identity`
leem metadados da coleta e usam parâmetros explícitos da URL como fallback.
`DocumentIdentity` deriva `attachment:<id>` se há anexo e `document:<id>` nos
demais registros identificados. O processo integra a chave de comparação fora da
disputa individual. `CanonicalCandidate` e `select_canonical` já suportavam esse
contrato desde a etapa 1.2. O seletor mantém limiar e margem inclusivos e abstém em
empate. A escolha da identidade do vencedor usa `winner_identity`, preservando a
propriedade legada `winner_candidate_id` como ID de anexo.

Os adaptadores e os sidecars continuam serializando o mesmo objeto de identidade
V2. A chave é derivada ao carregar os IDs. O reprocessador histórico também lê
`identity` explícita e registra divergências entre fontes. Nos 88 snapshots
de referência, ele registrou URLs de origem divergentes entre campos persistidos,
sem divergências nos IDs de documento ou anexo e com a mesma chave tipada dos
leitores por família. Os testes de adaptadores, evidência e comparação verificam a
forma legada e a forma V2. A associação do inventário de descoberta, a fila de
revisão e as consolidações de ACT/TED foram inspecionadas. Estas últimas usam
identidade e URL para adjudicar proveniência e não participam da disputa canônica.

## Elegibilidade e vencedores

| Família | Elegíveis antes → depois | Vencedor ou publicação antes → depois |
| --- | --- | --- |
| PT | 3 → 3 | `document:6256890` (964) em 60092.000208/2017-25 e `document:6872406` (968) em 60093.000587/2017-43 continuam selecionados. O anexo `3257012` (917) continua em Silver, com margem observada de 51 |
| ACT | 7 → 7 | 60090.000572/2024-34 mantém o documento `8661398`, score 143 e motivo `canonical.selected`. A identificação muda do stem do arquivo para `document:8661398`. Os outros seis elegíveis continuam abaixo do limiar |
| TED V2 | 0 → 0 | Nenhum vencedor nas duas execuções. As 11 linhas do sidecar, referentes a 10 snapshots distintos, ficaram bloqueadas pelo critério de função. Os 10 registros Gold do CSV legado foram preservados |
| Administrativos | Sem disputa | Os 23 registros publicados no CSV legado foram preservados. A decisão canônica continua `NOT_EVALUATED` no V2 |

As diferenças de elegibilidade aparecem nos testes sintéticos. Um ACT final sem
ID deixa de concorrer pelo basename e um TED interno que atende aos demais
critérios passa a poder vencer um anexo. A amostra real preservou todos os
vencedores, os scores, os estados de seleção e os motivos de decisão. As saídas
Gold e de auditoria de PT foram confrontadas integralmente, normalizando apenas
as referências entre as cópias. Os CSVs de TED e administrativos e os sidecars
V2 das quatro famílias também foram comparados.

## Validação

O replay usou cópias isoladas em `_tmp_identity_1_3/`, ignorado pelo Git.
`audit.py` materializou os inventários e as saídas pré e pós-alteração com dual
write V2. `verify.py` confrontou identidades, scores, estados, saídas e referências,
além de repetir o relatório de diagnóstico do ACT. Os 121 hashes SHA-256 da
baseline permaneceram iguais. Cada versão processou **88 snapshots sem falhas**.
Os oito JSONs auxiliares sem família, incluindo quatro sidecars de exportação,
ficaram `unresolved` nesse replay. Nenhum artefato institucional foi versionado.

```powershell
$env:OFFLINE_ONLY='true'
$env:DEBUG='false'
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_identity_1_3/references
.venv/Scripts/python.exe -m unittest discover -s tests -q
git diff --check
```

O validador da etapa 1.1 confirmou **655 referências**, zero referências quebradas
após a conversão da cópia, zero divergências de hash dos alvos e equivalência nas
quatro famílias entre diretórios. Exercitou promoção de staging e realocação de
121 artefatos. O fluxo de referência teve 88 snapshots processados, zero falhas e
quatro JSONs auxiliares sem família. Evidências locais em
`_tmp_identity_1_3/references/summary.json`, `verify.log` e `full_final.log`.

| Suíte completa | Executados | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Etapa 1.2 (`c335fda`) | 737 | 727 | 6 | 4 | 0 |
| Etapa 1.3 | 743 | 733 | 6 | 4 | 0 |

Os seis testes novos cobrem a disputa e a rastreabilidade de ACT e TED, a
proveniência administrativa e a identificação do vencedor no comparador.
As fixtures de publicação do ACT que dependiam de basename passaram a fornecer
um ID explícito. Os testes de regressão preservam empates, margens, limiares e
a decisão de diagnóstico do ACT sobre menções de portaria e plano de trabalho.
A suíte rodou offline com permissão de temporários equivalente à etapa 1.2.
Os quatro nomes de falhas nos dois logs conferem exatamente.

1. `test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`
2. `test_legacy_metrics_match_explicit_golden_master_offline`
3. `test_approved_precedence_adjudicates_all_21_baseline_conflicts`
4. `test_real_round_shared_counts_match_characterization`

## Arquivos e pendências

- `backend/app/services/act_normalizer.py` e `act_shadow_scoring.py` integram
  identificação, auditoria, tracking e inventário do ACT.
- `backend/app/services/ted_normalizer.py`,
  `documento_administrativo_normalizer.py` e `publication_comparison.py` tratam,
  respectivamente, a disputa V2 de TED, a identidade administrativa legada e
  o comparador de decisões.
- `tests/test_act_canonical_selection.py`, `test_act_handler.py`,
  `test_act_normalizer.py`, `test_act_shadow_scoring.py`,
  `test_ted_canonical_selection.py`, `test_administrativo_provenance.py` e
  `test_publication_comparison.py` cobrem a compatibilidade. Este relatório registra
  a auditoria e a comparação. O diff foi revisado e `git diff --check` passou.

O inventário legado de descobertas do ACT só persiste processo, título e dados de
busca. Sua associação por título pode ocultar descobertas homônimas na contagem
diagnóstica. Associá-las por identidade requer persistir IDs na descoberta, o que
fica para uma revisão específica. A escolha de diagnóstico do ACT ainda tem
ordenação secundária por comprimento de caminho. Ela não integra a identidade
nem a publicação Gold. O tratamento dos conflitos de URL e a associação por URL
nas consolidações de proveniência também ficam para análise própria.

Os scores negativos do ACT, a normalização monetária de TED e a proveniência do
dashboard permanecem pendências fora desta etapa. A próxima decisão é a revisão
humana da etapa 1.3.

Commit sugerido `fix(identidade): compatibilizar documentos internos entre famílias`.
