# bcb.credito_rural_municipio v1.0

Crédito rural de custeio por município, registro a registro, da entidade `CusteioMunicipioProduto` do SICOR. Contrato de fonte da função `bcb.credito_rural_municipio`; não é dataset.

## Fonte

| Fonte | Entidade | Descrição |
|---|---|---|
| BCB/SICOR (OData v2, Olinda) | `CusteioMunicipioProduto` | Valor e área de custeio por mês de emissão, município, produto, programa, subprograma, fonte de recursos, tipo de seguro, atividade e modalidade |

Sem fallback para a tabela da Base dos Dados.

## Schema

| Coluna | Tipo | Nullable | Unidade | Estável |
|---|---|---|---|---|
| `safra` | str | Não | — | Sim |
| `ano_emissao` | int | Não | — | Sim |
| `mes_emissao` | int | Não | — | Sim |
| `uf` | str | Não | — | Sim |
| `cod_municipio` | int | Não | — | Sim |
| `municipio` | str | Não | — | Sim |
| `produto` | str | Não | — | Sim |
| `cd_produto` | str | Não | — | Sim |
| `finalidade` | str | Não | — | Sim |
| `cd_programa` | str | Sim | — | Sim |
| `cd_sub_programa` | str | Sim | — | Sim |
| `cd_fonte_recurso` | str | Sim | — | Sim |
| `cd_tipo_seguro` | str | Sim | — | Sim |
| `cd_atividade` | str | Sim | — | Sim |
| `cd_modalidade` | str | Sim | — | Sim |
| `valor` | float | Sim | BRL | Sim |
| `area_financiada` | float | Sim | ha | Sim |
| `fonte` | str | Não | — | Sim |

**Chave primária:** `[ano_emissao, mes_emissao, cod_municipio, cd_produto, finalidade, cd_programa, cd_sub_programa, cd_fonte_recurso, cd_tipo_seguro, cd_atividade, cd_modalidade]`

**Restrições:** `ano_emissao >= 2013`, `1 <= mes_emissao <= 12`, `valor >= 0`, `area_financiada >= 0`

- Uma linha por registro da fonte, sem agregar. A saída vem ordenada pela chave primária.
- `safra` no formato `AAAA/AA` (ex.: `2023/24`), de julho a junho, derivada do ano e do mês de emissão; o SICOR não publica safra.
- `cod_municipio` é o código IBGE de 7 dígitos publicado pela fonte (`codIbge`); `uf` sai dos dois primeiros dígitos dele.
- `municipio` repassa o nome como a fonte publica (ex.: `SORRISO`), sem espaços nas pontas.
- `produto` é o nome da fonte normalizado, sem aspas, sem acento e em minúsculas (ex.: `cana-de-acucar`), que pode diferir do apelido aceito no argumento `produto`; `cd_produto` é o código do produto na fonte.
- `finalidade` é sempre `custeio`.
- `cd_programa`, `cd_sub_programa`, `cd_fonte_recurso`, `cd_tipo_seguro`, `cd_atividade` e `cd_modalidade` são os códigos da fonte, sem os nomes.
- `valor` em BRL; `area_financiada` em hectares, com zero em operações sem área (pecuária, por exemplo).
- `fonte` é sempre `bcb_odata`.
- Resultado vazio vem com as 18 colunas e os tipos do contrato.

## Regras da fonte

- **Só custeio:** a entidade municipal de investimento (`InvestMunicipioProduto`) não traz código IBGE, só o código do cadastro de municípios do BCB, e o agrobr não a lê. O SICOR não publica comercialização por município e produto.
- **Sem quantidade de contratos:** a entidade municipal não publica a quantidade, e o contrato não tem `qtd_contratos`.
- **Sem chave declarada:** a entidade não declara chave. A chave primária do contrato é a combinação que não se repetiu nos registros conferidos; uma repetição na fonte levanta `ContractViolationError`.
- **Safra em curso:** a safra que contém o dia de hoje ainda recebe contratos. A função avisa com `UserWarning` e registra `safra_em_curso` e `meses_cobertos` em `MetaInfo.source_details`.

## Histórico de versões

| Versão | Mudança |
|---|---|
| v1.0 | Contrato inicial |

## Exemplo

```python
from agrobr import bcb

# Sorriso/MT, safra 2023/24, todos os produtos: 175 registros
df = await bcb.credito_rural_municipio("Sorriso", safra="2023/24")

# Só soja: 68 registros, R$ 538.888.233,54 e 113.403,79 ha
soja = await bcb.credito_rural_municipio(5107925, safra="2023/24", produto="soja")
```

## Schema JSON

Disponível em `agrobr/schemas/bcb_credito_rural_municipio.json`.

```python
from agrobr.contracts import get_contract

contract = get_contract("bcb_credito_rural_municipio")
print(contract.to_json())
```
