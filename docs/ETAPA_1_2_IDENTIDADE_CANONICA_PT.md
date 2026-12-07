# Etapa 1.2 — Identidade canônica dos Planos de Trabalho

Status: **IMPLEMENTED**, aguardando revisão humana. Etapa 1.3 não iniciada.

## Diagnóstico confirmado

A etapa 1.1 já estava preservada em `0589de40299003da5299faa8efb1ee1c74e0f1bb`
(`fix: preserve artifact references across staged publication`). O worktree rastreado
estava limpo no início; não foi necessário criar outro commit para preservá-la.

Na versão local, `_pt_document_identity` já recuperava separadamente `document_id`
e `candidate_id` de `collection` ou dos parâmetros explícitos `id_documento` e
`id_anexo` da URL. A aquisição (`identity_from_source_url`, `build_document_identity`,
tracking e persistência de snapshots) também preservava essa distinção. O problema
estava no consumo: `apply_pt_canonical_selection` exigia `candidate_id`,
`CanonicalCandidate` rejeitava identidades apenas documentais e `select_canonical`
detectava duplicação apenas por `candidate_id`. A identificação do vencedor de PT
também dependia desse campo.

Na coleta `20261201T073301-40601a4ca847`, de 01/12/2026, foram confirmados 36 snapshots
de PT em 16 processos: 26 sem `candidate_id`, dos quais 23 com `document_id` e 16
classificados como `valid_for_requested_type`. Os documentos 6256890 e 6872406 já
eram completos antes da seleção, com scores 964 e 968. Eram excluídos somente pela
exigência de identidade de anexo. A correção de referências da etapa 1.1 estava
presente e não era a causa dessa exclusão.

## Estratégia e compatibilidade

- `DocumentIdentity.canonical_key` deriva `attachment:<candidate_id>` quando há
  anexo; caso contrário, `document:<document_id>`. Sem ambos, retorna `None`.
- `canonical_identity` retorna a tupla `(process_id, canonical_key)` quando há
  processo e identidade. Essa composição evita colisão entre processos sem depender
  de delimitadores em uma string concatenada.
- Nenhum ID original é preenchido com outro tipo de ID. `to_dict`/`from_dict` e o
  formato de identidade V2 permanecem iguais; a chave pode ser reconstruída depois
  de qualquer serialização. Não houve migração nem alteração de versão de schema.
- O seletor compartilhado aceita identidade documental ou de anexo e rejeita
  repetição de identidade tipada no mesmo processo. Seus cálculos não mudaram.
- PT filtra e identifica o vencedor pela nova chave. A coluna aditiva
  `canonical_key` é exportada na auditoria e nos CSVs Gold, ao lado do `processo`.
  `canonical_candidate_id` continua sendo somente o ID original do anexo, ficando
  vazio para documentos internos. Consumidores não devem usar esse campo isolado
  como indicação de ausência de vencedor; devem consultar estado e chave canônica.
- `winner_candidate_id` permanece compatível: retorna `None` para um vencedor
  interno. `winner_identity` contém a identidade completa. O consumidor PT foi
  atualizado; ACT e TED mantêm seus filtros e identificação de vencedores atuais.
  Documentos administrativos não tiveram suas regras alteradas.
- Caminho, basename, posição na árvore, rodada e horário de captura não compõem
  a chave. O caminho continua exclusivamente como referência da evidência.

Duplicatas são tratadas conservadoramente, sem fusão: todas as ocorrências da mesma
chave no processo ficam em Silver, com `canonical.ineligible.duplicate_identity`.
Isso inclui um mesmo ID de anexo associado a documentos diferentes. Não se escolhe
uma cópia por ordem, caminho ou score. Outros candidatos distintos continuam a
competir. Esse comportamento exige revisão da evidência repetida antes de publicá-la;
não foi necessário aplicá-lo à coleta examinada, que não contém chaves duplicadas.

Ausência de identidade recebe `canonical.ineligible.missing_identity`. Candidatos
semanticamente válidos que não passam nos requisitos documentais já existentes
recebem `canonical.ineligible.documentary_requirements_not_met`; seu
`classification_reason` original permanece intacto. Minutas e conteúdos não
canônicos mantêm seus motivos de classificação. Os diagnósticos não relaxam gates.

## Comparação antes/depois

| Métrica | Etapa 1.1 | Etapa 1.2 |
| --- | ---: | ---: |
| Snapshots PT | 36 | 36 |
| Identidades aceitas quanto ao requisito documental/anexo | 10 | 33 |
| Candidatos elegíveis após todos os gates | 1 | 3 |
| `INELIGIBLE` | 35 | 33 |
| `SELECTED` | 1 | 2 |
| `UNRESOLVED` após competir | 0 | 1 |
| Processos com PT Gold | 1 | 2 |
| Sem qualquer identidade documental/anexo | 3 | 3 |

Identidade recuperada significa habilitação de uma chave a partir de um ID já
presente, não criação ou descoberta de novos identificadores. Dos 23 documentos
internos recuperados, dois se tornaram elegíveis, 14 continuam incompletos e sete
continuam não canônicos. Considerando também anexos, os 33 inelegíveis finais
compreendem 21 válidos semanticamente sem requisitos documentais completos, nove
não canônicos e três sem identidade.

### Vencedores e scores

| Processo | Antes | Depois | Motivo e margem |
| --- | --- | --- | --- |
| 60092.000208/2017-25 | Nenhum | `document:6256890`, score 964 | `canonical.selected`; único elegível |
| 60093.000587/2017-43 | `attachment:3257012`, document_id 6870299, score 917 | `document:6872406`, score 968 | `canonical.selected`; segundo colocado 917, margem 51 |
| Outros 14 processos com snapshots PT | Nenhum | Nenhum | Nenhum candidato passa todos os gates |

Os outros processos são: 08650.063489/2021-11, 60090.000269/2020-16,
60090.000445/2023-54, 60090.000572/2024-34, 60090.000590/2026-88,
60090.000692/2021-99, 60090.000702/2025-10, 60090.001126/2022-85,
60090.001292/2025-24, 60090.001314/2025-56, 60090.001393/2025-03,
60092.000220/2021-16, 60092.000322/2022-12 e 60093.000183/2021-36.

Limiar efetivo: **0**. Margem mínima efetiva: **1**. O candidato de 917 permanece
com seus IDs e score originais, em Silver/`UNRESOLVED`. O diagnóstico de decisão
`canonical.selected` é compartilhado pela disputa, inclusive pelo perdedor; o campo
`canonical_state` indica qual linha foi selecionada, conforme o comportamento anterior.
Os documentos 820799 (152 pontos) e 1028007 (153 pontos), dos dois processos
investigados, continuam incompletos e fora da disputa.

### Chaves documentais recuperadas

Cada ID abaixo corresponde a `document:<ID>`, contextualizado pelo processo.

| Processo | document_id | Score | Resultado |
| --- | --- | ---: | --- |
| 08650.063489/2021-11 | 7366691 | 704 | Incompleto |
| 60090.000269/2020-16 | 5123898 | 367 | Incompleto |
| 60090.000445/2023-54 | 7384414 | 704 | Incompleto |
| 60090.000572/2024-34 | 8661629 | 241 | Incompleto |
| 60090.000572/2024-34 | 8975747 | 711 | Incompleto |
| 60090.000590/2026-88 | 10342499 | 730 | Incompleto |
| 60090.000692/2021-99 | 5322988 | -715 | Não canônico |
| 60090.000692/2021-99 | 5478244 | -715 | Não canônico |
| 60090.000692/2021-99 | 5464500 | -715 | Não canônico |
| 60090.000692/2021-99 | 5338574 | -715 | Não canônico |
| 60090.000692/2021-99 | 5336174 | -715 | Não canônico |
| 60090.001126/2022-85 | 7253415 | 706 | Incompleto |
| 60090.001314/2025-56 | 10228671 | 130 | Incompleto |
| 60090.001393/2025-03 | 9705966 | 706 | Incompleto |
| 60092.000208/2017-25 | 6256890 | 964 | Selecionado / Gold |
| 60092.000208/2017-25 | 820799 | 152 | Incompleto |
| 60092.000220/2021-16 | 6220120 | 323 | Incompleto |
| 60092.000322/2022-12 | 9017637 | 704 | Incompleto |
| 60092.000322/2022-12 | 8845665 | -715 | Não canônico |
| 60092.000322/2022-12 | 8965392 | -715 | Não canônico |
| 60093.000183/2021-36 | 7034370 | 347 | Incompleto |
| 60093.000587/2017-43 | 1028007 | 153 | Incompleto |
| 60093.000587/2017-43 | 6872406 | 968 | Selecionado / Gold |

Nenhuma chave duplicada nem coincidência numérica entre chaves de documentos
internos e de anexos foi encontrada nesta amostra. O teste sintético com números
iguais confirma a separação dos namespaces. Os três snapshots sem identidade
permanecem inelegíveis; não foi inferido ID de nome, processo ou caminho.

## Validação e evidências locais

Todos os procedimentos foram offline. A fonte `backend/output` foi somente lida;
121 arquivos foram comparados por SHA-256 antes/depois, sem mudanças. As cópias,
artefatos e logs ficam em `_tmp_identity_1_2/`, ignorado pelo Git. Nenhum documento
institucional foi adicionado ao versionamento.

O comparador local `compare.py` foi executado em `before` antes da alteração e em
`after` depois dela. Em cada cópia, executou os exportadores PT, ACT, TED e
administrativo, com dual write V2 ativo, e `reprocess_directory`. O analisador
`analyze.py` conferiu identidades, scores, classificação e completude dos 36 PTs:
todos permaneceram iguais. Também comparou 117 artefatos JSON/CSV fora das saídas
`pt_*`, incluindo saídas das outras famílias, sem diferenças após normalizar
referências. Resultados: `before.json`, `after.json` e `analysis.log`.

O reprocessador processou **88 snapshots sem falhas** em ambas as cópias. Os oito
arquivos `unresolved` nesses diretórios são artefatos JSON auxiliares, incluindo os
quatro sidecars gerados pelo dual write, não falhas dos 88 snapshots.

O validador da etapa 1.1 foi também executado:

```powershell
$env:OFFLINE_ONLY='true'; $env:DEBUG='false'
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_identity_1_2/references_final
```

Resultado em `references_final/summary.json`: 655 referências verificadas, zero quebradas
após a migração da cópia, zero divergências de hash dos alvos, 121 artefatos
comparados entre localização absoluta e relativa, equivalência das quatro famílias.
Promoção de staging e mudança de diretório também exercitadas. Nesse fluxo,
88 snapshots processados, zero falhas e quatro JSONs auxiliares não resolvidos.
O campo `canonical_changes: 0` desse validador mede equivalência entre localizações
com a mesma versão do código, não a comparação funcional entre as etapas 1.1 e 1.2.

### Testes

```powershell
$env:OFFLINE_ONLY='true'; $env:DEBUG='false'
.venv/Scripts/python.exe -m unittest discover -s tests -q
```

| Execução | Executados | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Referência informada da etapa 1.1 | 722 | 712 | 6 | 4 | 0 |
| Medição local antes da mudança, fora do sandbox | 722 | 712 | 6 | 4 | 0 |
| Etapa 1.2 | 737 | 727 | 6 | 4 | 0 |

Os 15 testes novos reproduziram a deficiência na versão anterior (11 falhas e seis
erros, incluindo subtestes) e passaram após a correção. Um teste existente do seletor
foi ajustado: agora exige ausência de ambos os IDs para rejeitar identidade vazia.
Não houve remoção de cobertura de duplicatas.

Cobertura nova: documento interno; anexo com ambos os IDs; colisão numérica entre
tipos; ausência de identidade; ausência de promoção de incompletos; reprocessamento,
rodada, caminho e ordem; evidência repetida; anexo associado a documentos distintos;
documentos distintos no mesmo processo; contexto entre processos; limiar/margem/empate;
scores 964 e 968 versus 917; aquisição e serialização; identidade V2 e caminho da
evidência; URL ambígua; round-trip de decisão compartilhada.

Também foi executada uma seleção de **130 testes, todos aprovados**, dos módulos
`test_pt_canonical_identity`, `test_pt_normalizer`, `test_canonical_selection`,
`test_acquisition_identity`, `test_normalization_contract`, `test_contract_adapters`,
`test_artifact_references`, `test_act_canonical_selection`,
`test_ted_canonical_selection` e `test_administrativo_provenance`.

As quatro falhas preexistentes foram reproduzidas antes e depois:

1. `test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`: 0 versus 9.
2. `test_legacy_metrics_match_explicit_golden_master_offline`: golden master divergente.
3. `test_approved_precedence_adjudicates_all_21_baseline_conflicts`: 22 versus 21.
4. `test_real_round_shared_counts_match_characterization`: 0 versus 1.

A primeira tentativa dentro do sandbox teve 48 erros e oito falhas, associados a
`WinError 5` em temporários e efeitos subsequentes. A repetição com permissão ampliada
reproduziu a referência acima. Não foram alterados testes ou regras para ocultar
essas falhas ambientais. Logs: `baseline_tests.log`, `baseline_tests_unrestricted.log`,
`red.log`, `focused.log` e `full_tests_final.log`.

## Arquivos e revisão

- `backend/app/services/normalization_contract.py`: propriedades derivadas de identidade.
- `backend/app/services/canonical_selection.py`: aceitação e unicidade tipadas.
- `backend/app/services/pt_normalizer.py`: elegibilidade, vencedor, duplicatas,
  diagnósticos e coluna aditiva de auditoria/Gold.
- `tests/test_canonical_selection.py`: atualização do contrato de identidade ausente.
- `tests/test_pt_canonical_identity.py`: 15 testes sintéticos.
- `docs/ETAPA_1_2_IDENTIDADE_CANONICA_PT.md`: este relatório.

Diff completo revisado e `git diff --check` sem erros. Sem dependências novas,
mudanças nos pesos/scores, limiar, margem, completude, normalização de campos,
classificação semântica, consolidação ou proveniência. Sem alteração na aquisição,
navegação, busca, esperas, quantidade coletada ou valores monetários de TED.
Nenhum acesso ao SEI, nova coleta, push, deploy ou alteração de baseline.

## Limitações e entrega

Permanecem as quatro falhas de referência, três PTs sem identidade verificável e os
candidatos barrados pelos demais gates. Duplicatas são retidas para revisão, sem
tentativa de consolidá-las. O formato serializado V2 continua derivável dos IDs
originais; a nova coluna de chave não é inserida nas identidades V2 existentes.
O reprocessador individual V2 não realiza disputa entre documentos; a evidência de
seleção/Gold vem do exportador PT executado sobre o conjunto completo.

Etapa 1.2 sem commit, aguardando revisão humana; nenhum avanço para 1.3.
Mensagem sugerida: `fix(pt): selecionar documentos internos por identidade canônica tipada`.
