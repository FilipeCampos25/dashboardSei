# Etapa 4.2 — Normalização de número, ano e identificação institucional

**Status `VALIDATED`.** A aprovação para prosseguimento foi confirmada em 09/12/2026 após a conferência dos cadastros dos dois PTs promovidos. A Etapa 4.1 está `VALIDATED` desde 08/12/2026 e está registrada no commit `436cb576d255b2ec15242c7434bc781ff32f908e`. O commit `5a562187b55cff9b47a702c739027cbe9899be61` da Etapa 3.3 permanece no histórico.

A análise usa a coleta congelada de 01/12/2026 e os inventários das [Etapas 3.3](ETAPA_3_3_VALIDACAO_INTEGRADA_CANONICA.md) e [4.1](ETAPA_4_1_NORMALIZACAO_MONETARIA.md). Os processos e identificadores abaixo referenciam capturas locais. `—` indica valor vazio no contrato. Linhas de texto e coordenadas de tabela começam em 1.

## Campos, fontes e consumidores

| Família | Contrato e extração | Consumidores |
| --- | --- | --- |
| TED | O Bronze contém texto, título, tabelas e metadados de coleta. O normalizador projeta `numero_ted`, `ano_ted`, `unidade_descentralizadora` e `unidade_descentralizada` com campos `*_raw` e `*_source`. A regra anterior exigia `número/ano`, priorizava `snapshot.title` e admitia menções ao TED no corpo. Na identificação institucional, os rótulos cadastrais orientavam candidatos tabulares e havia fallback textual e legado. | Silver retém candidatos e planos. O exportador escreve Gold legado, diagnóstico `ted_field_diagnostics_latest.csv` e sidecar V2. `ted_field_policy` fornece aplicabilidade. A seleção usa completude, e o dashboard lê os campos já publicados. |
| ACT | `numero_acordo` conserva o formato combinado de negócio. `orgao_convenente`, `orgao_convenente_nome`, `orgao_convenente_sigla`, `orgao_intermediario` e `unidade_responsavel` são distintos. A precedência de número é cabeçalho, título selecionado e título capturado. A qualificação, a tabela de partes e as cláusulas sustentam o papel. Os campos de gestor identificam pessoas e ficam no contrato de gestão. | O contrato de normalização alimenta o CSV legado, `act_field_diagnostics_latest.csv`, o sidecar V2, o comparador e a seleção. A revisão consome completude e estados de campo. |
| PT | `parceiro` vinha de rótulos no texto, com fallback da prévia. `preview_numero_act` é metadado já existente da prévia e pode alimentar a apresentação do processo. O plano possui identidade documental própria. | A seleção e os exportadores PT usam o contrato legado e os campos V2. A proveniência nova vincula `parceiro` ao cabeçalho da parte, à célula de unidade do cadastro ou à qualificação textual. |
| Administrativo | `origem` e `destino` identificam os papeis de comunicação. A captura já conta com rótulos textuais, campos por função e referências tipadas de documentos mencionados. `documento` e `document_id` são os identificadores das respectivas camadas. | O CSV administrativo publica origem e destino. O sidecar V2 conserva a política por função e as evidências do endereçamento. O consumidor de referências resolve a identidade e o artefato de origem. |

Os contratos vigentes das quatro famílias não projetam CNPJ, UG, gestão ou UO como campos escalares institucionais. O cadastro TED distingue esses códigos da razão social ou do nome da unidade. A evidência bruta mantém o identificador quando ele ocupa a mesma célula ou linha do campo extraído. A sigla do ACT tem campo próprio. Nas demais famílias, a grafia explicitamente capturada permanece no nome e na evidência. Os valores `processo`, `documento`, `document_id`, `candidate_id` e a chave canônica vêm do fluxo de identidade já existente. O ano em um número de processo e os números de documentos citados ficam vinculados à sua própria origem.

## TED — Inventário e adjudicação

Na tabela, D é a unidade descentralizadora e R é a unidade descentralizada. CENSIPAM em uma célula de resultado designa o Centro Gestor e Operacional do Sistema de Proteção da Amazônia quando o nome por extenso está na captura. A grafia original, inclusive `Amazónia` no formulário de 2017 e `Censipam` nos planos, é preservada na saída correspondente.

| Processo e documento | Número e ano antes → depois | D e R antes → depois | Evidência, situação e causa |
| --- | --- | --- | --- |
| `60090.000165/2024-27` · `document:8080147` | `05/2024`, confirmado | D `CENSIPAM` → nome completo com sigla. R `410003/00001` → Departamento de Projetos de Infraestrutura e de Inclusão Digital - DEPIN/SETEL/MCom | Cabeçalho na linha 13. Tabela 2, linhas 2 e 4, coluna 1, identifica as unidades antes dos rótulos de autoridade. A regra ignorava o prefixo `a)` e buscava a UG. `410003/00001` é o código/gestão da CGRL/MCOM, nomeada em outra linha. `110511/00001` identifica a UG descentralizadora. |
| `60090.000453/2017-52` · `attachment:364767`, doc. `935996` | `—/—`, ausentes no cabeçalho | D `—` → Centro Gestor e Operacional do Sistema de Proteção da Amazónia. R `—` → Conselho Nacional de Desenvolvimento Científico e Tecnológico - CNPQ | Linha 5 termina em `N°` vazio. A recebedora aparece primeiro, linhas 6–11, e a repassadora nas linhas 52–57. Cada bloco traz `CNPJ` e `RAZÃO SOCIAL` antes da linha de valor. Os pares de códigos UG/gestão aparecem em linhas próprias, `364102 / 36201` e `110511 / 00001`. O extrator anterior exigia rótulos do modelo moderno. |
| `60090.000567/2022-60` · `document:6254200` | `01/2022`, confirmado | D CENSIPAM. R Universidade Federal da Bahia - UFBA. | Cabeçalho linha 22. Cadastro, tabela 2 e rótulos das linhas 49 e 67. UG recebedora `153038/00001`, linha 89. |
| `60090.000777/2021-77` · `document:4962706` | `01/2021`, confirmado | D CENSIPAM. R Instituto Nacional de Pesquisas Espaciais - INPE. | Cabeçalho linha 22. Cadastro, tabela 2 e linhas 47 e 65. A UG recebedora está sem valor na linha 79. A UG responsável pela execução, na linha 81, tem papel próprio. |
| `60090.000840/2025-07` · `attachment:4663375`, doc. `9411345` | `04/2025`, confirmado como referência do plano | D Ministério dos Povos Indígenas - MPI. R CENSIPAM. | Título do plano na linha 4 e cadastros textuais nas linhas 6–11 e 31–36. Os valores descrevem a evidência Silver do plano. |
| `60090.001286/2024-96` · `attachment:4638138`, doc. `9367095` | `—/—`, ausentes no título do plano | D Ministério dos Povos Indígenas - MPI. R CENSIPAM. | Título na linha 4 sem identificador. Cadastros textuais nas linhas 7–12 e 36–42 confirmam os papeis. |
| `60092.000087/2026-11` · `document:10143988` | `1/2026`, confirmado no documento | D CENSIPAM. R Universidade Federal do Pará (UFPA). | Cabeçalho na linha 10. A árvore mostra `2` em um rótulo de seleção, de autoridade inferior ao cabeçalho textual. Tabela 1 e linhas 22 e 51 confirmam as partes. A linha 29 nomeia uma coordenação interna e a 66 identifica a UG da recebedora como `153063/15230`. |
| `60092.000266/2020-54` · `document:3554312` | `—/—` → `12/2020` | D CENSIPAM. R UNIVERSIDADE FEDERAL DO PARÁ. | O cabeçalho na linha 22 traz `12/CENSIPAM/2020`, formato que a expressão anterior não aceitava. Tabela 2 e linhas 49 e 65 confirmam os papeis. A linha 79 traz UG, gestão e sigla UFPA. A linha 81 identifica CTIC como responsável pela execução. |
| `60092.000353/2023-54` · `document:8090246` | `01/2024`, confirmado | D CENSIPAM. R Universidade Federal do Pará - UFPA. | Linha 10 registra ano diferente do ano do processo. Tabela 2 e linhas 21 e 49 confirmam as partes. |
| `60093.000180/2022-83` · `document:6965090` | `01/2023`, confirmado | D CENSIPAM. R Universidade Federal de Minas Gerais - UFMG. | Linha 12 registra ano diferente do ano do processo. Tabela 2, linhas textuais 23, 37 e 53. A linha 75 distingue a UG `153062` da gestão `15229`. |

O extrator agora aceita cabeçalhos próprios com barra, sigla intermediária ou `de`, preserva zeros e resolve número e ano em células rotuladas. Fontes documentais de mesma autoridade e valores distintos geram `CONFLICT`. A divergência com um título de menor autoridade fica no diagnóstico. Um cabeçalho explícito pode sustentar apenas o número. O ano permanece vazio até haver evidência própria. Os resultados TED incluem proveniência para texto, título e células tanto na exportação quanto no replay individual.

Os cadastros TED usam os rótulos de papel em qualquer ordem. O extrator reconhece o prefixo de seção `a)`, limita o nome pelos rótulos subsequentes, aceita o nome da UG como fallback quando rotulado e exclui um código isolado como nome. No formulário linearizado, `repassadora` e `recebedora` guiam a leitura da razão social junto ao CNPJ. Nomes de autoridade, coordenações funcionais e referências no corpo ficam sujeitos ao contexto do rótulo.

## ACT, PT e administrativos — Defeitos e evidências

| Família, processo e documento | Antes → depois | Evidência e causa |
| --- | --- | --- |
| ACT `60090.000572/2024-34` · `document:8661398` | Contraparte `Universidade Federal do Amazonas` → `Universidade Federal do Amazonas - UFAM`. Sigla `—` → `UFAM`. | Qualificação na linha 21, com nome e sigla entre parênteses. A limpeza legada descartava a sigla antes da projeção. |
| ACT `60090.001292/2025-24` · `attachment:4748821`, doc. `9560724` | `Marinha do Brasil` → `Marinha do Brasil - MB`; sigla `—` → `MB`. Órgão intermediário `ESTADO` → `Estado-Maior da Armada - EMA` | Qualificação a partir da linha 26, `A Marinha do Brasil (MB), por intermédio do Estado-Maior da Armada (EMA)`. A fórmula celebratória está quebrada nas linhas 19–20. A antiga busca encerrava a leitura na primeira quebra e a limpeza removia o acrônimo. A qualificação resolve o vínculo. O número combinado `1-2025/mb/diger` conserva a representação do contrato e a evidência mantém `1-2025/MB/DIGER`. |
| ACT `60090.000615/2022-10` · `attachment:2852106`, doc. `6094342` | Intermediário `CENTRAL DE` → `—`; contraparte `—` nos dois replays | Linhas 14–15 citam a Central de Compras na fórmula da União. O texto contém múltiplos partícipes e a qualificação a partir da linha 38 também nomeia uma secretaria. Sem contraparte singular adjudicada, o fragmento não sustenta o papel de intermediário dessa contraparte. Número `109/2022` confirmado na linha 11. |
| PT `60090.000572/2024-34` · `document:8661629` e `document:8975747` | Parceiro `—` → `Universidade Federal do Amazonas (UFAM)` | Nas duas capturas, tabela 2, linha 2, coluna 2, `Unidade` sob `PARTÍCIPE 2`. O nome também aparece no texto linearizado, separado do cabeçalho e do CNPJ. |
| PT `60090.000590/2026-88` · `document:10342499` | Parceiro `—` → `Secretaria de Estado da Casa Civil do Estado do Acre (SECC)` | Quadro `PARTÍCIPE 2`, linha rotulada `Unidade`. |
| PT `60090.001393/2025-03` · `document:9705966` | Parceiro `—` → `Instituto Militar de Engenharia (IME)` | Quadro `PARTÍCIPE 2`, linha rotulada `Unidade`. |
| PT `60092.000322/2022-12` · `document:9017637` | Parceiro `—` → `Associação dos Terminais Portuários e Estações de Transbordo de Cargas da Bacia Amazônica (AMPORT)` | Quadro `PARTÍCIPE 2`, linha rotulada `Unidade`. |
| PT `60090.000269/2020-16` · `document:5123898` | Parceiro `—` → `EMBRAPA` | Tabela 2, linha 1, `1.2. PARTÍCIPE 2 - EMBRAPA`. A linha 2 registra CNPM como unidade operacional. A célula da parte sustenta a sigla preservada no campo de parceiro. |
| PT `60090.000702/2025-10` · `attachment:4747606` e `attachment:4779190` | Parceiro `—` → `Instituto Nacional de Pesquisas Espaciais` nos replays individuais | Na primeira captura, as linhas 11–12 qualificam o INPE como partícipe 1 e as linhas 23–24 qualificam o Censipam como partícipe 2. Na segunda, os pares estão nas linhas 10–11 e 19–20. O CNPJ concatenado ao nome é um identificador do cadastro. |
| PT `60090.001292/2025-24` · `attachment:4748843`, doc. `9560852` | Parceiro `—` → `Estado-Maior da Armada (EMA)` no replay individual | Linhas 19–20 qualificam o EMA como partícipe 1. Linhas 50–51 qualificam o CENSIPAM como partícipe 2. O rótulo do cadastro e a identidade das partes sustentam o parceiro mesmo com a ordem invertida. |
| PT `08650.063489/2021-11`, `60090.000445/2023-54`, `60090.001126/2022-85`, `60092.000208/2017-25`, `60093.000183/2021-36` e `60093.000587/2017-43` | Parceiro `—` → valor da qualificação apresentado por documento no inventário complementar | Nos quadros modernos, a seção `1.2. PARTÍCIPE` separa cabeçalho e linha `Unidade`. No PDF da PRF, a sequência consta nas linhas 37–39. Nos modelos antigos, o cabeçalho `2. PARTÍCIPE` ou `2. CONVENIENTE` precede nome e sigla da instituição. Exemplos nas linhas 125–130 do PT `820799`, 41–43 do PT `998161` e 121–123 do PT `1028007`. |
| Administrativo `60090.000702/2025-10` · `attachment:4779176`, doc. `9612995` | Destino `—` → `Centro Gestor e Operacional do Sistema de Proteção da Amazônia - CENSIPAM` | Ofício. Linha 7 da captura, no bloco entre a saudação da linha 4 e o assunto na linha 12. A linha identifica a instituição separadamente do cargo e do destinatário pessoal. |
| Administrativo `60090.001049/2022-63` · `document:7732269` | Destino `—` → `Diretoria Operacional (DIOPE)`, `Diretoria Técnica (DITEC)`, `Centro Regional de Manaus (CR-MN)`, `Centro Regional de Belém (CR-BE)` e `Centro Regional de Porto Velho (CR-PV)` | Despacho, linhas 19–23. Cada endereçamento é explícito e tem sua própria evidência. O texto do CSV reúne os cinco destinatários na ordem documental. |
| Administrativo `60090.001132/2024-02` · `document:10463195` | Destino `—` → `Diretoria Operacional (DIOPE)` | Despacho, linha 16, antes do assunto na linha 20. |
| Administrativo `60092.000208/2017-25` · `document:709923` | Destino `—` → `Censipam` | Memorando. Linha 15 endereça ao diretor-geral do Censipam. A sigla figura na numeração do memorando na linha 9. |
| Administrativo `60090.001292/2025-24` · `document:10211347` | Destino `—` → `Estado-Maior do 9º Distrito Naval` | Ofício. Linha 17 identifica a unidade por meio do cargo do destinatário, no bloco de endereçamento anterior ao assunto. |

O número ACT mantém a precedência entre fontes. Cabeçalhos repetidos com valores incompatíveis agora geram conflito no mesmo nível de autoridade, e a busca encerra na primeira cláusula. A qualificação do intermediário fica vinculada ao nome da contraparte e diagnósticos de partes mantêm a grafia observada. A deduplicação exige correspondência do nome, com siglas compatíveis quando ambas estão presentes. O PT conserva os rótulos textuais que já reconhecia. A leitura adicional usa a célula de unidade ou a identificação explícita do partícipe na tabela. No texto linearizado, usa os cadastros rotulados que identificam Censipam e a contraparte. Nomes conflitantes com a mesma autoridade geram `CONFLICT`. A recuperação de destino administrativo é delimitada pelo cabeçalho do documento e pelo assunto. As políticas preexistentes de origem, ação, prazo e datas continuam aplicáveis.

## Elegibilidade, publicação e integridade

| Processo e candidato | Efeito observado com as regras existentes |
| --- | --- |
| PT `60090.000702/2025-10`, `attachment:4747606` | O cadastro confirmou INPE. A completude passou de parcial a completa, e a pontuação mudou de 671 para 911. O candidato passou de `INELIGIBLE` para `SELECTED` e foi publicado em Gold. |
| PT `60090.000702/2025-10`, `attachment:4779190` | O mesmo parceiro foi confirmado no cadastro. A pontuação mudou de 670 para 910, o plano ficou completo e a decisão passou de `INELIGIBLE` para `UNRESOLVED`. Permaneceu em Silver como segundo candidato na seleção. |
| PT `60090.001292/2025-24`, `attachment:4748843` | O cadastro confirmou EMA. A completude passou de parcial a completa, e a pontuação mudou de 649 para 889. O candidato passou de `INELIGIBLE` para `SELECTED` e foi publicado em Gold. |
| TED `60092.000266/2020-54`, `document:3554312` | O número e ano recuperados elevaram a pontuação de completude de 2 para 3. A identidade vencedora e a publicação coincidiram com a Etapa 4.1. |
| TED `60090.000453/2017-52`, `attachment:364767` | As unidades foram recuperadas. O formulário continuou no Gold legado e o V2 manteve a abstenção. O número e ano continuam vazios. |

Outros quatro candidatos PT melhoraram de estado de normalização e pontuação com o parceiro preenchido. `attachment:5078638` no processo `08650.063489/2021-11`, `document:820799` em `60092.000208/2017-25`, e `attachment:391947` e `document:1028007` em `60093.000587/2017-43` passaram de `extraido_sem_padrao` para `parcial_padronizado` e continuaram em Silver. O replay individual diferencia os 17 preenchimentos PT em documento da projeção de prévia do processo. Os dois PTs publicados na etapa anterior conservaram as identidades e a seleção.

A conferência final cotejou os registros Gold `9558507` e `9560852` com as capturas dos respectivos anexos. INPE e EMA figuram no cadastro de partícipes que também identifica o Censipam. Os trechos do corpo que apenas mencionam instituições ficaram fora da adjudicação. A completude exige parceiro e objeto documentais, início e término em ordem e metas ou ações. A seleção ainda exige validação documental, identidade canônica única, piso de zero e margem mínima de um ponto. Em `60090.000702/2025-10`, `911 − 910 = 1` atingiu a margem. Em `60090.001292/2025-24`, o único candidato elegível atingiu 889.

| Publicação | Etapa 4.1 | Etapa 4.2 |
| --- | ---: | ---: |
| PT Gold | 2 | 4 |
| ACT Gold | 7 | 7 |
| TED Gold legado | 8 | 8 |
| TED vencedores canônicos V2 | 7 | 7 |
| Administrativos publicados | 22 | 22 |

Os dez valores monetários TED e suas evidências conferiram com a Etapa 4.1. O global de `60090.000453/2017-52` segue em R$ 3.587.600,00. A comparação manteve as identidades dos 88 registros e os campos fora do escopo de cada família. Os dois replays produziram 131 artefatos de exportação e 88 envelopes individuais semanticamente equivalentes, incluindo a ordem das evidências em cada registro. A execução invertida percorreu os caminhos de snapshot em ordem oposta e inverteu a entrada dos seletores e a ordem das linhas do manifesto quando aplicável.

O validador confirmou 655 referências após relocação, com zero quebras, divergências de hash ou mudanças canônicas no teste de portabilidade. A auditoria comparou mais 199 referências de evidência dos campos desta etapa, 89 nas exportações e 110 nos replays individuais. Os caminhos resolveram para as capturas e identidades correspondentes, incluindo as células referenciadas. Os 121 arquivos congelados conferiram individualmente por SHA-256 com o inventário da Etapa 3.1. Digest consolidado `f6f14994f6160aa6ebfa7a139bf2fcc4ae9dd9a2d8427ce7fe41fde1abb9a3be`.

## Arquivos, testes e revisão

| Arquivos | Alteração |
| --- | --- |
| `backend/app/services/ted_normalizer.py` | Número, ano e papeis institucionais TED, com diagnóstico por campo e origem documental. |
| `backend/app/services/act_normalizer.py` | Limites da extração do número, tratamento de conflito, qualificação da contraparte e vínculo com o intermediário. |
| `backend/app/services/pt_normalizer.py` | Leitura de cadastro de partícipes em tabela e texto, proveniência e conflito de nomes. |
| `backend/app/services/documento_administrativo_normalizer.py` | Destino por endereçamento institucional no cabeçalho. |
| `backend/app/services/offline_reprocessor.py` | Projeção individual dos diagnósticos e evidências com a identidade recuperada. |
| `tests/test_ted_normalizer.py`, `tests/test_ted_provenance.py`, `tests/test_act_normalizer.py`, `tests/test_pt_normalizer.py`, `tests/test_administrativo_context_fields.py`, `tests/test_offline_reprocessor.py` | Fixtures sintéticas e asserções de formato, precedência, evidência em células, papéis, nomes, conflitos, referências e compatibilidade V2. |

| Execução | Executados | Aprovados | Ignorados | Falhas | Erros |
| --- | ---: | ---: | ---: | ---: | ---: |
| Etapa 4.1, referência | 775 | 765 | 6 | 4 | 0 |
| Etapa 4.2, suíte final | 786 | 776 | 6 | 4 | 0 |

As quatro falhas preexistentes repetiram as mesmas asserções.

- `test_document_gold_invariants.DocumentGoldInvariantTests.test_frozen_legacy_empty_gold_sentinels_are_blocked_in_shadow_v2`. Zero sentinelas observadas, nove esperadas.
- `test_legacy_characterization.LegacyCharacterizationTests.test_legacy_metrics_match_explicit_golden_master_offline`. Divergência das métricas legadas em relação ao golden master histórico.
- `test_parcerias_descontinuadas_normalizer.ParceriasDescontinuadasNormalizerTests.test_approved_precedence_adjudicates_all_21_baseline_conflicts`. 22 conflitos observados, 21 esperados.
- `test_pipeline_metrics.PipelineMetricsTests.test_real_round_shared_counts_match_characterization`. Zero processos com múltiplas marcações Gold PT, um esperado.

A execução usou `OFFLINE_ONLY=true`, `DEBUG=false` e `PYTHONPATH=backend;.`. Os replays e o validador usaram `V2_DUAL_WRITE=true`. A suíte completa teve acesso aos temporários do Python para contornar a restrição conhecida de ACL do Windows. A revisão incluiu o diff completo, `git diff --check`, o teste de higiene de segredos da suíte e a conferência do índice Git. A alteração preexistente do relatório da Etapa 3.3 ficou fora do commit aprovado da Etapa 4.1 e do escopo de implementação da Etapa 4.2.

```powershell
.venv/Scripts/python.exe -m unittest discover -s tests -q
.venv/Scripts/python.exe _tmp_etapa_3_3/replay_identity.py identity_42_accept
.venv/Scripts/python.exe _tmp_etapa_3_3/verify_identity.py identity_42_accept
.venv/Scripts/python.exe scripts/validate_artifact_references.py backend/output _tmp_etapa_3_3/references_identity_42_accept
.venv/Scripts/python.exe _tmp_etapa_3_3/check_identity_42.py
git diff --check
```

Os scripts locais auxiliares, logs e saídas ficam em `_tmp_etapa_3_3/`, ignorado pelo Git. Para repetir o replay e a relocação, use destinos de teste novos. `full_identity_42_accept.log`, `replay_identity_42_accept.log` e `references_identity_42_accept.log` registram a rodada final.

## Limitações e pendências

A validação usa o conteúdo congelado e preserva a incerteza em capturas indiretas, anexos sem adjudicação e campos que dependem de outra fonte. O ACT de INPE em `60090.000702/2025-10` tem cabeçalho com número do processo, sem número de ACT confirmado. O ACT de Rondônia mantém conflito entre rótulos de unidade responsável. No memorando administrativo `60093.000587/2017-43` o destinatário é indicado pelo cargo de diretor-geral, com instituição esperada em outra evidência. Notas técnicas e despachos seguem o perfil por função para origem e destino, com preenchimento quando há endereçamento explícito. Campos institucionais de formulários ilegíveis e a autoridade de certas assinaturas continuam sujeitos aos limites da captura.

Assinaturas e vigências ficam para a Etapa 4.3. A Etapa 4.4 recebe os quadros que dependem de recuperação estrutural mais ampla. A Etapa 5 recebe a conciliação entre documentos. A execução ocorreu offline e usou o conteúdo documental já capturado.

Commit independente `fix(normalizacao): vincular numero e instituicoes a evidencia documental`. O hash consta no relatório da Etapa 4.3.

## Inventário complementar por captura

Valores sem seta coincidem entre as Etapas 4.1 e 4.2. Os valores de PT desta tabela são do replay individual, sem a prévia de processo. `Sem valor resolvido` indica ausência de evidência suficiente para o rótulo e papel inspecionados, inclusive em anexos Silver.

### ACT

A coluna Contraparte apresenta o valor do campo combinado e, quando há evidência, a sigla própria entre colchetes. A unidade responsável pertence ao contrato de gestão. O universo inclui instrumentos, cópia legada, publicações, minutas, planos e telas de navegação.

| Processo e identidade | Número do acordo | Contraparte | Intermediário | Unidade responsável | Evidência ou situação |
| --- | --- | --- | --- | --- | --- |
| `08650.063489/2021-11` · document:7366509 | 2/2023 | POLÍCIA RODOVIÁRIA FEDERAL - PRF [PRF] | — | — | cabeçalho e qualificação ou fórmula celebratória do acordo |
| `08650.063489/2021-11` · attachment:3569586, doc. 7465364 | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60090.000269/2020-16` · document:5123692 | 1/2021 | EMPRESA BRASILEIRA DE PESQUISA AGROPECUÁRIA - EMBRAPA [EMBRAPA] | — | — | cabeçalho e qualificação ou fórmula celebratória do acordo |
| `60090.000445/2023-54` · document:7384212 | 3/2023 | VISIONA TECNOLOGIA ESPACIAL S/A | — | — | cabeçalho e qualificação ou fórmula celebratória do acordo |
| `60090.000445/2023-54` · attachment:3524751, doc. 7381850 | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60090.000572/2024-34` · document:8661398 (cópia de exportação) | 3/2024 | Universidade Federal do Amazonas → Universidade Federal do Amazonas - UFAM [UFAM] | — | — | qualificação ou vínculo adjudicado na tabela de defeitos |
| `60090.000572/2024-34` · document:8661398 | 3/2024 | Universidade Federal do Amazonas → Universidade Federal do Amazonas - UFAM [UFAM] | — | — | qualificação ou vínculo adjudicado na tabela de defeitos |
| `60090.000590/2026-88` · document:10342276 | 1/2026 | ESTADO DO ACRE | — | — | cabeçalho e qualificação ou fórmula celebratória do acordo |
| `60090.000615/2022-10` · attachment:2852106, doc. 6094342 | 109/2022 | — | CENTRAL DE → — | — | qualificação ou vínculo adjudicado na tabela de defeitos |
| `60090.000702/2025-10` · attachment:4828525, doc. 9697943 | — | INSTITUTO NACIONAL DE PESQUISAS ESPACIAIS | — | — | contraparte confirmada na qualificação. Número ausente do cabeçalho, que cita o processo |
| `60090.001292/2025-24` · attachment:4748821, doc. 9560724 | 1-2025/mb/diger | Marinha do Brasil → Marinha do Brasil - MB [MB] | ESTADO → Estado-Maior da Armada - EMA | — | qualificação ou vínculo adjudicado na tabela de defeitos |
| `60092.000220/2021-16` · attachment:2133034, doc. 4664458 | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60093.000125/2020-21` · document:2966550 | 09/2020 | ESTADO DE RONDÔNIA, REPRESENTADO PELA SECRETARIA DE ESTADO DO DESENVOLVIMENTO AMBIENTAL - SEDAM [SEDAM] | — | — (conflito de rótulos) | cabeçalho e qualificação ou fórmula celebratória do acordo |
| `60093.000125/2020-21` · sem chave canônica na captura (posição 002 na árvore) | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60093.000125/2020-21` · sem chave canônica na captura (posição 003 na árvore) | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60093.000125/2020-21` · document:3016478 | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60093.000183/2021-36` · document:7034184 | 1/2023 | Companhia de Pesquisa de Recursos Minerais - CPRM [CPRM] | — | — | cabeçalho e qualificação ou fórmula celebratória do acordo |
| `60093.000183/2021-36` · attachment:3404329, doc. 7154730 | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |
| `60093.000183/2021-36` · attachment:3338751, doc. 7027095 | — | — | — | — | campos do instrumento sem aplicação nesta função ou captura insuficiente |

### PT

| Processo e identidade | Parceiro | Evidência ou situação |
| --- | --- | --- |
| `08650.063489/2021-11` · sem chave canônica na captura (posição 001 na árvore) | — | captura insuficiente ou indireta |
| `08650.063489/2021-11` · sem chave canônica na captura (posição 002 na árvore) | — | captura insuficiente ou indireta |
| `08650.063489/2021-11` · attachment:5078638, doc. 10134818 | — → Polícia Rodoviária Federal (PRF) | qualificação textual |
| `08650.063489/2021-11` · sem chave canônica na captura (posição 004 na árvore) | — | captura insuficiente ou indireta |
| `08650.063489/2021-11` · document:7366691 | — → Polícia Rodoviária Federal (PRF) | tabela 2, linha 2, col. 2 |
| `60090.000269/2020-16` · document:5123898 | — → EMBRAPA | tabela 2, linha 1, col. 1 |
| `60090.000445/2023-54` · attachment:3420277, doc. 7184884 | VISIONA TECNOLOGIA ESPACIAL S/A - VISIONA | qualificação textual |
| `60090.000445/2023-54` · document:7384414 | — → VISIONA TECNOLOGIA ESPACIAL S/A - VISIONA | tabela 2, linha 2, col. 2 |
| `60090.000572/2024-34` · document:8661629 | — → Universidade Federal do Amazonas (UFAM) | tabela 2, linha 2, col. 2 |
| `60090.000572/2024-34` · document:8975747 | — → Universidade Federal do Amazonas (UFAM) | tabela 2, linha 2, col. 2 |
| `60090.000590/2026-88` · document:10342499 | — → Secretaria de Estado da Casa Civil do Estado do Acre (SECC) | tabela 2, linha 2, col. 2 |
| `60090.000692/2021-99` · document:5322988 | — | captura insuficiente ou indireta |
| `60090.000692/2021-99` · document:5478244 | — | captura insuficiente ou indireta |
| `60090.000692/2021-99` · document:5464500 | — | captura insuficiente ou indireta |
| `60090.000692/2021-99` · document:5338574 | — | captura insuficiente ou indireta |
| `60090.000692/2021-99` · document:5336174 | — | captura insuficiente ou indireta |
| `60090.000702/2025-10` · attachment:4747606, doc. 9558507 | — → Instituto Nacional de Pesquisas Espaciais | qualificação textual |
| `60090.000702/2025-10` · attachment:4833910, doc. 9708618 | — | sem valor resolvido no cadastro avaliado |
| `60090.000702/2025-10` · attachment:4779190, doc. 9613017 | — → Instituto Nacional de Pesquisas Espaciais | qualificação textual |
| `60090.001126/2022-85` · document:7253415 | — → COMANDO DE OPERAÇÕES AEROESPACIAIS - COMAE | tabela 2, linha 2, col. 2 |
| `60090.001292/2025-24` · attachment:4748843, doc. 9560852 | — → Estado-Maior da Armada (EMA) | qualificação textual |
| `60090.001314/2025-56` · attachment:5135315, doc. 10228628 | — | sem valor resolvido no cadastro avaliado |
| `60090.001314/2025-56` · attachment:5003296, doc. 10004697 | — | sem valor resolvido no cadastro avaliado |
| `60090.001314/2025-56` · document:10228671 | — | sem valor resolvido no cadastro avaliado |
| `60090.001393/2025-03` · document:9705966 | — → Instituto Militar de Engenharia (IME) | tabela 2, linha 2, col. 2 |
| `60092.000208/2017-25` · document:6256890 | Universidade Federal do Pará | qualificação textual |
| `60092.000208/2017-25` · document:820799 | — → UNIVERSIDADE FEDERAL DO PARÁ - UFPA | qualificação textual |
| `60092.000220/2021-16` · document:6220120 | — | sem valor resolvido no cadastro avaliado |
| `60092.000322/2022-12` · document:9017637 | — → Associação dos Terminais Portuários e Estações de Transbordo de Cargas da Bacia Amazônica (AMPORT) | tabela 2, linha 2, col. 2 |
| `60092.000322/2022-12` · document:8845665 | — | captura insuficiente ou indireta |
| `60092.000322/2022-12` · document:8965392 | — | captura insuficiente ou indireta |
| `60093.000183/2021-36` · document:7034370 | — → Companhia de Pesquisa de Recursos Minerais - CPRM | tabela 2, linha 2, col. 2 |
| `60093.000587/2017-43` · attachment:391947, doc. 998161 | — → INSTITUTO FEDERAL DE EDUCAÇÃO, CIÊNCIA E TECNOLOGIA DE RONDÔNIA - IFRO | qualificação textual |
| `60093.000587/2017-43` · document:1028007 | — → INSTITUTO FEDERAL DE EDUCAÇÃO, CIÊNCIA E TECNOLOGIA DE RONDÔNIA - IFRO | qualificação textual |
| `60093.000587/2017-43` · document:6872406 | Instituto Federal de Educação, Ciência e Tecnologia de Rondônia – IFRO | qualificação textual |
| `60093.000587/2017-43` · attachment:3257012, doc. 6870299 | Instituto Federal de Educação, Ciência e Tecnologia de Rondônia – IFRO | qualificação textual |

### Administrativos

| Processo e identidade | Origem | Destino | Evidência ou situação |
| --- | --- | --- | --- | --- |
| `08650.063489/2021-11` · sem chave canônica na captura | — | — | captura insuficiente ou sem papel confirmado |
| `60000.006323/2025-03` · document:9477212 | — | — | origem e destino esperados em outra evidência |
| `60090.000269/2020-16` · document:4728086 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000445/2023-54` · document:7179000 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000572/2024-34` · document:8268524 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000590/2026-88` · document:10253806 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000615/2022-10` · document:6175026 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000656/2025-59` · document:9059665 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000692/2021-99` · document:4741942 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.000702/2025-10` · attachment:4779176, doc. 9612995 | — | — → Centro Gestor e Operacional do Sistema de Proteção da Amazônia - CENSIPAM | endereçamento no cabeçalho |
| `60090.000811/2026-18` · document:10187618 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.001049/2022-63` · document:7732269 | — | — → Diretoria Operacional (DIOPE) / Diretoria Técnica (DITEC) / Centro Regional de Manaus (CR-MN) / Centro Regional de Belém (CR-BE) / Centro Regional de Porto Velho (CR-PV) | endereçamento no cabeçalho |
| `60090.001126/2022-85` · document:7149474 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.001132/2024-02` · document:10463195 | — | — → Diretoria Operacional (DIOPE) | endereçamento no cabeçalho |
| `60090.001292/2025-24` · document:10211347 | — | — → Estado-Maior do 9º Distrito Naval | endereçamento no cabeçalho |
| `60090.001314/2025-56` · document:9594337 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60090.001393/2025-03` · document:9569346 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60092.000208/2017-25` · document:709923 | — | — → Censipam | endereçamento no cabeçalho |
| `60092.000220/2021-16` · document:4854874 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60092.000322/2022-12` · document:8866885 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60093.000125/2020-21` · document:2781334 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60093.000183/2021-36` · document:6559594 | — | — | origem e destino fora do perfil de campos da função, sem rótulo explícito |
| `60093.000587/2017-43` · document:991710 | — | — | origem e destino esperados em outra evidência |
