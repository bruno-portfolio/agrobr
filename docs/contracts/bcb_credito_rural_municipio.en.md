# bcb.credito_rural_municipio v1.0

Rural operating-cost credit (`custeio`) by municipality, record by record, from SICOR's `CusteioMunicipioProduto` entity. Source contract of the `bcb.credito_rural_municipio` function; it is not a dataset.

## Source

| Source | Entity | Description |
|---|---|---|
| BCB/SICOR (OData v2, Olinda) | `CusteioMunicipioProduto` | Operating-cost value and area by issue month, municipality, product, programme, sub-programme, funding source, insurance type, activity and modality |

No fallback to the Base dos Dados table.

## Schema

| Column | Type | Nullable | Unit | Stable |
|---|---|---|---|---|
| `safra` | str | No | — | Yes |
| `ano_emissao` | int | No | — | Yes |
| `mes_emissao` | int | No | — | Yes |
| `uf` | str | No | — | Yes |
| `cod_municipio` | int | No | — | Yes |
| `municipio` | str | No | — | Yes |
| `produto` | str | No | — | Yes |
| `cd_produto` | str | No | — | Yes |
| `finalidade` | str | No | — | Yes |
| `cd_programa` | str | Yes | — | Yes |
| `cd_sub_programa` | str | Yes | — | Yes |
| `cd_fonte_recurso` | str | Yes | — | Yes |
| `cd_tipo_seguro` | str | Yes | — | Yes |
| `cd_atividade` | str | Yes | — | Yes |
| `cd_modalidade` | str | Yes | — | Yes |
| `valor` | float | Yes | BRL | Yes |
| `area_financiada` | float | Yes | ha | Yes |
| `fonte` | str | No | — | Yes |

**Primary key:** `[ano_emissao, mes_emissao, cod_municipio, cd_produto, finalidade, cd_programa, cd_sub_programa, cd_fonte_recurso, cd_tipo_seguro, cd_atividade, cd_modalidade]`

**Constraints:** `ano_emissao >= 2013`, `1 <= mes_emissao <= 12`, `valor >= 0`, `area_financiada >= 0`

- One row per source record, without aggregation. The output is sorted by the primary key.
- `safra` in `YYYY/YY` format (e.g. `2023/24`), from July to June, derived from the issue year and month; SICOR does not publish the crop year.
- `cod_municipio` is the 7-digit IBGE code published by the source (`codIbge`); `uf` comes from its first two digits.
- `municipio` passes the name through as the source publishes it (e.g. `SORRISO`), with surrounding spaces removed.
- `produto` is the source name normalised, without quotes, without accents and in lower case (e.g. `cana-de-acucar`), which may differ from the alias accepted in the `produto` argument; `cd_produto` is the source's product code.
- `finalidade` is always `custeio`.
- `cd_programa`, `cd_sub_programa`, `cd_fonte_recurso`, `cd_tipo_seguro`, `cd_atividade` and `cd_modalidade` are the source codes, without names.
- `valor` in BRL; `area_financiada` in hectares, with zero for operations without area (livestock, for example).
- `fonte` is always `bcb_odata`.
- An empty result comes with the 18 columns and the contract types.

## Source rules

- **Operating costs only:** the municipal investment entity (`InvestMunicipioProduto`) has no IBGE code, only the code from BCB's municipality register, and agrobr does not read it. SICOR does not publish marketing by municipality and product.
- **No contract count:** the municipal entity does not publish the count, and the contract has no `qtd_contratos`.
- **No declared key:** the entity declares no key. The contract's primary key is the combination that did not repeat in the records checked; a repetition at the source raises `ContractViolationError`.
- **Crop year in progress:** the crop year containing today still receives contracts. The function warns with `UserWarning` and records `safra_em_curso` and `meses_cobertos` in `MetaInfo.source_details`.

## Version history

| Version | Change |
|---|---|
| v1.0 | Initial contract |

## Example

```python
from agrobr import bcb

# Sorriso/MT, crop year 2023/24, all products: 175 records
df = await bcb.credito_rural_municipio("Sorriso", safra="2023/24")

# Soybeans only: 68 records, R$ 538,888,233.54 and 113,403.79 ha
soja = await bcb.credito_rural_municipio(5107925, safra="2023/24", produto="soja")
```

## JSON Schema

Available at `agrobr/schemas/bcb_credito_rural_municipio.json`.

```python
from agrobr.contracts import get_contract

contract = get_contract("bcb_credito_rural_municipio")
print(contract.to_json())
```
