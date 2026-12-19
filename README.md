# Atividade 3: Calango Agro

O projeto usa o Prefect para coletar dados do clima e calcular indenizações e alertas para as 40 apólices da carteira, distribuídas em 20 municípios. O fluxo calcula as decisões; não realiza pagamentos.

## Como rodar

Com o Docker Desktop aberto, execute na pasta do projeto:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\deploy.ps1
docker compose ps -a
docker compose exec worker-coleta python -m calango.segredo
```

O último comando cadastra a chave do OpenWeatherMap em um Secret Block. A entrada é oculta; não coloque a chave em nenhum arquivo. O container `deploy` cadastra os fluxos e encerra com código 0.

Abra o [Prefect local](http://127.0.0.1:4213), vá até **Deployments → coleta-climatica/diaria** e inicie uma execução com `modo=real`. A coleta também fica agendada para **06h**, no fuso `America/Sao_Paulo`. A indenização não tem agenda própria.

## Arquitetura e regras

- O Compose sobe Prefect 3.7.6, PostgreSQL e dois workers no pool `calango`, um para coleta e outro para decisões. O código dos fluxos está na imagem dos workers.
- A coleta usa `@flow` e uma `@task` com retentativas, enviada em paralelo pelo `.submit()` do Prefect. Cada município é consultado uma vez por tentativa. O Open-Meteo fornece chuva dos 30 dias anteriores, chuva prevista de hoje até os próximos seis dias e temperatura atual. O OpenWeatherMap fornece a segunda temperatura. Diferença maior que 3 °C marca o município como suspeito. Com mais de 20% dos municípios em falha, a coleta termina com erro.
- A Automation dispara a indenização somente quando a coleta termina como **Completed**. Ela passa só o ID da coleta. O segundo fluxo carrega o arquivo do volume compartilhado e calcula cada apólice. Chuva abaixo do limite gera `valor_segurado × fator`. Entre o limite e 120% dele, inclusive, gera alerta se a previsão for menor que 5 mm. Falhas e suspeitas vão para conferência manual, sem indenização nem alerta.

## Decisões

| Problema | Como tratei e por quê |
| --- | --- |
| Coleta lenta | As consultas são paralelas e as apólices da mesma cidade reaproveitam a captura, pra não fazer trabalho duplicado. |
| Um erro interrompia tudo | Cada cidade tem retentativas e uma falha pontual não para a coleta. Acima de 20%, o cálculo não deve rodar. |
| Dependência do notebook | A agenda fica no Prefect. O Docker pode rodar numa máquina que permaneça ligada. |
| Pagamento com dado ruim | Ausência de chuva não vira zero. Dados inválidos e divergências de temperatura vão pra revisão. |
| Falta de auditoria | Os dois workers acessam `/dados/rodadas/DATA/ID_DA_COLETA/`. Lá ficam a carteira usada, a coleta por município e um JSON de decisões por apólice. O ID separa rodadas do mesmo dia. |
| Chave exposta | A chave fica no Secret Block. O erro registra a fonte e o código HTTP, sem imprimir a URL. |

## Evidências

O [PDF de evidências](evidencias.pdf) reúne os prints do laboratório e a validação real de **19/12/2026**: 20 municípios coletados sem falha, 1 município suspeito e 40 apólices processadas pela Automation. Foram 13 indenizações calculadas, 2 casos de conferência manual e 25 sem ação.

Para repetir o teste de alerta ou de falha sem depender do clima do dia, execute a coleta com `modo=demo-sucesso` ou `modo=demo-falha` no Prefect. Esses dois modos usam dados simulados e são marcados como tal no log e nos arquivos. No primeiro, 1 de 20 municípios falha e o cálculo segue; no segundo, 5 de 20 falham e o cálculo não é disparado.

