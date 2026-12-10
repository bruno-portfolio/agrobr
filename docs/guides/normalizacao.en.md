# Normalization

The `agrobr.normalize` module standardizes Brazilian agricultural data to enable cross-referencing across different sources. It has 40 functions organized into 7 sub-modules.

## IBGE Municipalities

5,571 municipalities with 7-digit IBGE codes. Accent/case-insensitive lookup.

```python
from agrobr.normalize import (
    buscar_municipios,
    ibge_para_municipio,
    municipio_para_ibge,
    resolver_municipio,
)

# Name to IBGE code
municipio_para_ibge("Rondonópolis")        # 5107602
municipio_para_ibge("RONDONOPOLIS")        # 5107602 (no accent, uppercase)
municipio_para_ibge("rondonopolis", "MT")  # 5107602 (disambiguate by state)

# IBGE code to info
ibge_para_municipio(5107602)
# {'codigo_ibge': 5107602, 'nome': 'Rondonópolis', 'uf': 'MT'}

# Partial search
buscar_municipios("sorriso", uf="MT")
# [{'codigo_ibge': 5107925, 'nome': 'Sorriso', 'uf': 'MT'}]
buscar_municipios("sorriso", uf="XX")  # InvalidParameterError, listing the valid codes
buscar_municipios("santo", limite=-1)  # InvalidParameterError (negative limit)

# Use the full municipality name and the state when available
municipio_para_ibge("Brasília")                 # 5300108 (DF)
municipio_para_ibge("Brasília de Minas", "MG")  # 3108602
municipio_para_ibge(5107602)                    # InvalidParameterError: nome is not text
municipio_para_ibge("Bom Jesus")                # InvalidParameterError: ambiguous, 5 municipalities (PB, PI, RN, RS, SC); pass uf

# Full name or IBGE code, raising instead of guessing
resolver_municipio("sorriso")           # {'codigo_ibge': 5107925, 'nome': 'Sorriso', 'uf': 'MT'}
resolver_municipio("5107925")           # the same (code as int or str)
resolver_municipio("Bom Jesus", "PI")   # {'codigo_ibge': 2201903, 'nome': 'Bom Jesus', 'uf': 'PI'}
resolver_municipio("Bom Jesus")         # InvalidParameterError: ambiguous, lists the 5 and asks for uf
resolver_municipio("Santa Rita", "MG")  # InvalidParameterError: not found, lists the candidates
```

`resolver_municipio` is the rule behind the `municipio` parameter of the functions that filter by municipality:
the name matches in full, ignoring case, accents and repeated spaces, and never by fragment (`"Santa Rita"` is
not `"Santa Rita do Sapucaí"`). A name shared by several municipalities, an unknown name, a code outside the
registry or a municipality from another state raise `InvalidParameterError` listing the candidates.

Former spellings that sources still publish lead to the current municipality: `"Açu"` (Assú/RN), `"Arês"` (Arez/RN),
`"São Luiz"` (São Luiz do Anauá/RR), `"Fortaleza do Tabocão"` (Tabocão/TO), `"Santo Antônio do Leverger"`
(Santo Antônio de Leverger/MT), `"Muquém de São Francisco"` (Muquém do São Francisco/BA) and `"Poxoréo"` (Poxoréu/MT),
as listed in IBGE's Municipal Toponymic Changes. An acute accent (`´`), a backtick (`` ` ``) or typographic quotes
(`’`, `‘`) in place of the apostrophe count as `'`: `"Conquista D´Oeste"`, as FUNAI publishes it, is Conquista D'Oeste/MT.

`ibge_para_municipio`, `buscar_municipios`, `coordenada_para_municipio` and `resolver_municipio` return copies: changing the returned
dict does not affect the next query.

Data from the [IBGE Localities API](https://servicodados.ibge.gov.br/api/docs/localidades) — free to use.

## Joining by municipality

Municipal datasets carry the `cod_municipio` column (`Int64`, the 7-digit IBGE code), the same in all of them, so the join
needs no conversion:

```python
from agrobr import datasets

pam = await datasets.producao_anual("soja", ano=2023, nivel="municipio", uf="MT")
zarc = await datasets.zoneamento_agricola(produto="soja", uf="MT")
joined = pam.merge(zarc, on="cod_municipio")
```

Where a row is not a municipality, `cod_municipio` is null: state and Brazil rows of the IBGE surveys, the CONAB fallback (by
state) and PSR policies without a code. The previous columns stay:

| Dataset | Previous column | Type | `cod_municipio` |
|---|---|---|---|
| `producao_anual`, `pecuaria_municipal`, `extrativismo_vegetal`, `silvicultura`, `censo_agropecuario`, `censo_agropecuario_historico`, `censo_agropecuario_legado` | `localidade_cod` | int, at any level | municipality rows only |
| `cadastro_rural` | `cod_municipio_ibge` | int | the same value |
| `queimadas` | `municipio_id` | int | the same value |
| `desmatamento` (DETER) | `municipio_id` | text | as an integer |
| `seguro_rural` | `cd_ibge` | text | as an integer; null without a code |
| `uso_do_solo` (municipal) | `geocodigo` | text | as an integer; null when the code has no state prefix |
| `zoneamento_agricola` | `geocodigo` | text | as an integer |

`censo_agropecuario_municipal_1985` stays out: 1985 municipalities do not map 1:1 to today's codes, and the name comes as read. `precos_diesel` and `movimentacao_portuaria`
carry only the municipality name; to join them, use `municipio_para_ibge(nome, uf)` (above) and check the names that do not
match.

## Reverse Geocoding

Lookup `(lat, lon) → municipality` via nearest centroid. Zero HTTP, sub-ms. 5,571 municipalities with centroids from the [IBGE Meshes API](https://servicodados.ibge.gov.br/api/v3/malhas/).

```python
from agrobr.normalize import coordenada_para_municipio

# Coordinate to nearest municipality
coordenada_para_municipio(-12.74, -55.68)
# {'codigo_ibge': 5107925, 'nome': 'Sorriso', 'uf': 'MT'}

coordenada_para_municipio(-15.78, -47.93)
# {'codigo_ibge': 5300108, 'nome': 'Brasília', 'uf': 'DF'}

# Ocean / outside Brazil → None (threshold 1.5° ~167km)
coordenada_para_municipio(0, -30)
# None
```

Typical use case — filter SICAR by municipality from a coordinate:

```python
from agrobr.normalize import coordenada_para_municipio
from agrobr.alt import sicar

info = coordenada_para_municipio(lat, lon)
gdf = await sicar.imoveis_geo(info["uf"], municipio=info["nome"])
```

The opposite path, municipality to coordinate, is `listar_municipios(uf=None)`: it returns a list of dicts with
`codigo_ibge`, `nome`, `uf`, `lat` and `lon`, for every municipality or only those in `uf`, ordered by name (ties by
state). An invalid state raises `InvalidParameterError`, as in `buscar_municipios`. Each call returns fresh copies.

```python
from agrobr import nasa_power
from agrobr.normalize import listar_municipios

listar_municipios("MT")[0]
# {'codigo_ibge': 5100102, 'nome': 'Acorizal', 'uf': 'MT', 'lat': -15.1773, 'lon': -56.318}

for m in listar_municipios("MT"):
    df = await nasa_power.clima_ponto(m["lat"], m["lon"], inicio="2024-01-01", fim="2024-12-31")
```

`lat`/`lon` is the centroid of the municipality polygon according to the IBGE Meshes API, rounded to 4 decimal
places. It is not the municipal seat, and a centroid can fall outside the polygon.

## Crops

158 variants mapping to 43 canonical crops. Accepts Portuguese, English, with/without accents.

```python
from agrobr.normalize import normalizar_cultura, listar_culturas, is_cultura_valida

# Standardization
normalizar_cultura("SOJA")             # "soja"
normalizar_cultura("Soja em Grão")     # "soja"
normalizar_cultura("soybean")          # "soja"
normalizar_cultura("milho 2ª safra")   # "milho_2"
normalizar_cultura("café arábica")     # "cafe_arabica"
normalizar_cultura("boi gordo")        # "boi"
normalizar_cultura("cotton")           # "algodao"
normalizar_cultura("cafe_conillon")    # "cafe_robusta"
normalizar_cultura("castanha do pará") # "castanha_do_brasil"

# List canonical
listar_culturas()
# ['acucar', 'acucar_cristal', 'acucar_refinado', 'algodao', 'algodao_pluma',
#  'amendoim', 'arroz', 'aveia', 'batata', 'bezerro', 'boi', 'cafe',
#  'cafe_arabica', 'cafe_robusta', 'cana', 'castanha_do_brasil', 'cebola',
#  'centeio', 'cevada', 'etanol_anidro', 'etanol_hidratado', 'farelo_soja',
#  'feijao', 'feijao_1', 'feijao_2', 'feijao_3', 'frango_congelado',
#  'frango_resfriado', 'laranja', 'laranja_in_natura', 'laranja_industria',
#  'leite', 'mandioca', 'milho', 'milho_1', 'milho_2', 'milho_3', 'oleo_soja',
#  'soja', 'sorgo', 'suino', 'tomate', 'trigo']

# Validation
is_cultura_valida("soja em grão")  # True
is_cultura_valida("batata doce")   # False
```

## States and Regions

27 states with IBGE code, full name and region. Accepts abbreviation, full name, with/without accents.

```python
from agrobr.normalize import (
    normalizar_uf, validar_uf, uf_para_nome, uf_para_regiao,
    uf_para_ibge, ibge_para_uf, listar_ufs, listar_regioes,
)

normalizar_uf("São Paulo")     # "SP"
normalizar_uf("sp")            # "SP"
normalizar_uf("SAO PAULO")     # "SP"
normalizar_uf("mato grosso")   # "MT"
normalizar_uf(51)              # InvalidParameterError: entrada is not text

uf_para_nome("MT")             # "Mato Grosso"
uf_para_regiao("MT")           # "Centro-Oeste"
uf_para_ibge("MT")             # 51
ibge_para_uf(51)               # "MT"
uf_para_nome("XX")             # UnknownNameError, listing the valid codes

validar_uf("SP")               # True
validar_uf("XX")               # False

listar_ufs()                   # ['AC', 'AL', 'AP', 'AM', ..., 'TO']
listar_ufs("Sul")              # ['PR', 'RS', 'SC']
listar_ufs("sul")              # InvalidParameterError, listing the valid regions
listar_regioes()               # ['Norte', 'Nordeste', 'Centro-Oeste', 'Sudeste', 'Sul']
```

`UnknownNameError` is an `InvalidParameterError` and also a `KeyError`: an existing `except KeyError` still catches it.

`normalizar_uf`, `normalizar_municipio`, `normalizar_bioma`, `normalizar_praca` (also for `produto`), `slugificar_praca`,
`validar_uf`, `remover_acentos`, `municipio_para_ibge` and `buscar_municipios` reject anything that is not text (a
number, a list, `None`) with `InvalidParameterError`, which names the parameter and the value received. With text, the
return does not change: in `normalizar_uf` and `municipio_para_ibge`, a name that does not match still returns `None`;
in `normalizar_bioma`, the text itself.

Without `uf`, `municipio_para_ibge` rejects a name shared by more than one municipality (521 municipalities share 240
names, such as "Bom Jesus" and "Planalto") with the same `InvalidParameterError` as `resolver_municipio`, which lists the
candidates; before, it silently returned the code of the first one on the list, often from another state.

## Biomes

6 Brazilian biomes. Accepts with/without accents, case-insensitive. Used automatically in `desmatamento`, `queimadas` and `mapbiomas`.

```python
from agrobr.normalize import normalizar_bioma, BIOMAS_VALIDOS

normalizar_bioma("amazonia")        # "Amazônia"
normalizar_bioma("cerrado")         # "Cerrado"
normalizar_bioma("mata atlantica")  # "Mata Atlântica"
normalizar_bioma("  Caatinga  ")    # "Caatinga"
normalizar_bioma("desconhecido")    # "desconhecido" (passthrough)
normalizar_bioma(None)              # InvalidParameterError: bioma is not text

BIOMAS_VALIDOS
# {'Amazônia', 'Caatinga', 'Cerrado', 'Mata Atlântica', 'Pampa', 'Pantanal'}
```

## Crop Years

Crop-year dates in the Brazilian `YYYY/YY` format. The crop year runs from July to June.

```python
from agrobr.normalize import (
    safra_atual, normalizar_safra, validar_safra,
    safra_para_anos, anos_para_safra, safra_anterior, safra_posterior,
    periodo_safra, lista_safras,
)

safra_atual()                    # "2025/26" (between Jul/2025 and Jun/2026, by the Brasília date)
normalizar_safra("24/25")        # "2024/25"
normalizar_safra("2024/2025")    # "2024/25"
validar_safra("2024/25")         # True

safra_para_anos("2024/25")       # (2024, 2025)
anos_para_safra(2024, 2025)      # "2024/25"
safra_anterior("2024/25")        # "2023/24"
safra_posterior("2024/25")       # "2025/26"

periodo_safra("2024/25")         # (date(2024, 7, 1), date(2025, 6, 30))
lista_safras("2020/21", "2024/25")
# ['2020/21', '2021/22', '2022/23', '2023/24', '2024/25']
lista_safras(safra_inicio="2023/24", safra_fim="2024/25")  # ['2023/24', '2024/25']

normalizar_safra("abc")          # InvalidParameterError, listing the accepted formats
anos_para_safra(2024, 2026)      # InvalidParameterError (a season spans two consecutive years)
validar_safra("2024/23")         # False (non-consecutive years; also "2024/2024" and "2024/1925")
periodo_safra("2024/23")         # InvalidParameterError (non-consecutive years)
lista_safras("2025/26", "2024/25")  # InvalidParameterError (reversed range)
```

## Source dates

Dates that arrive from outside as text go through `dates.converter_coluna`, with the same rule on pandas 2 and 3: IBAMA
(`data_embargo`, `data_desembargo`), Acervo Fundiário (SIGEF, SNCI and settlement dates), CFTC (`data`), INMET (`data` of
the observations), MapBiomas Alerta (`data_deteccao`, `data_publicacao`), Queimadas (`data_hora_gmt`), ANA
(`data_construcao`), ANTAQ (`data_atracacao`), ANTT Toll, FUNAI, IMEA (`data_publicacao`), INCRA and Embrapa Solos
(`data_colet`).

- An unreadable value, or one with a year outside 1900–2099 (`DATA_ANO_MINIMO` and `DATA_ANO_MAXIMO`), becomes `NaT`. For
  IBAMA, so does an act date on a day after the file's own edition (`ULTIMA_ATUALIZACAO_RELATORIO`).
- When it discards any value, the query raises a `UserWarning` and puts the same message in `meta.validation_warnings`, with
  the source, the column and the number of present values that became `NaT` (an empty cell does not count).
- What happens next depends on the source: INMET drops the observation without a date (and the message says so), CFTC
  rejects the response with `ParseError`, and Embrapa Solos only takes a well-formed date to the rule: an impossible date
  (`2024-02-30`) or one outside the published format raises `ParseError`.

**Every date column of the public outputs, from sources and datasets, comes out as `datetime64[ns]`**, with the timezone
when the source publishes one, in pandas and in polars (`Datetime("ns")`). Without this, the unit varied by source and by
pandas version (`ns` on 2; `s`, `ms` or `us` on 3), and joining datasets on the date failed in polars. Without the date
rule, a date outside the `datetime64[ns]` range (before 1677 or after 2262) became `NaT` on pandas 2 and came out as
published on pandas 3.

```python
import pandas as pd
from agrobr.normalize import dates

dates.converter_datas(pd.Series(["2024-01-02", "1667-05-31"]), fonte="exemplo")
# DatasConvertidas(datas=[Timestamp('2024-01-02'), NaT] as datetime64[ns], descartadas=1)
```

## Published geometries

Polygon `_geo` outputs return geometry as the source publishes it, without repair: `desmatamento.prodes_geo` and
`deter_geo`, SFB (`cnfp_geo`, `concessoes_geo`, `ifn_conglomerados_geo`), `ibama.embargos_geo`,
`funai.terras_indigenas_geo`, `icmbio.ucs_geo`, `cnuc.ucs_geo`, `incra.quilombolas_geo`, `sicar.imoveis_geo`,
`mapbiomas_alerta.alertas_geo`, ANA (`hidrografia_geo`, `pivos_irrigacao_geo`, `demanda_irrigacao_geo`,
`disponibilidade_hidrica_geo`, `massas_dagua_geo`), Embrapa Solos (`mapa_solos_geo`, `perfis_geo`), IBGE
(`malha_municipal_geo`, `areas_urbanizadas_geo`) and Acervo Fundiário (`sigef_geo`, `snci_geo`, `assentamentos_geo`).

- An invalid non-null geometry (self-intersection, ring with too few points) raises a `UserWarning` and adds the same
  sentence to `meta.validation_warnings`, with the count in `meta.source_details` (`geometrias_invalidas`,
  `geometrias`): "IBAMA embargos: 1 de 23 geometrias inválidas como publicadas pela fonte; use make_valid antes de
  operações espaciais.". Null geometry does not count. Without invalid geometries, nothing changes.
- In the official IBAMA extract used by the tests, 1 of 23 polygons is invalid; in a PRODES extract in Pará, 292 of
  1,728. The check costs about 6 µs per polygon.
- Points (`queimadas.focos_geo`) are not checked, nor is `sicar.imoveis_geo_stream`, which yields block by block (a
  warning per block would be noise); check with `gdf.geometry.is_valid` if needed.
- For area, intersection or spatial joins, repair first: `gdf["geometry"] = gdf.geometry.make_valid()`.

## Units

Conversion between Brazilian agricultural units: bags, tonnes, bushels, arrobas, hectares.

The unit functions return `Decimal`; use `float(...)` before mixing with `float`.

```python
from agrobr.normalize import (
    converter, sacas_para_toneladas, toneladas_para_sacas,
    preco_saca_para_tonelada, preco_tonelada_para_saca,
)

# Generic conversion
converter(1, "ton", "sc60kg")           # Decimal('16.666…') (60kg bags)
converter(100, "sc60kg", "ton")         # Decimal('6.00')
converter(1, "ton", "bu", produto="soja")  # Decimal('36.7437…') (bushels)
converter(1, "arroba", "kg")            # Decimal('15')

# Price shortcuts
preco_saca_para_tonelada(145.50)        # Decimal('2425.000…') (BRL/ton from BRL/sc60kg)
preco_tonelada_para_saca(2425.0)        # Decimal('145.500…') (BRL/sc60kg from BRL/ton)

# Weight to volume
sacas_para_toneladas(1000)              # Decimal('60')
toneladas_para_sacas(60)                # Decimal('1000')

# Invalid input
converter(1, "galao", "kg")             # InvalidParameterError, listing the mass units
converter(1, "ton", "bu")               # InvalidParameterError: bushel requires a product (milho, soja, trigo)
sacas_para_toneladas(1000, peso_saca_kg=0)  # InvalidParameterError (bag weight must be positive)
```

## Encoding

Encoding detection and decoding for HTML/CSV from Brazilian sources (ISO-8859-1, Windows-1252, UTF-8).

```python
from agrobr.normalize import detect_encoding, decode_content, detect_encoding_chain

# Detect encoding of bytes (chardet)
encoding, confidence = detect_encoding(raw_bytes)   # ("iso-8859-1", 0.95)

# Decode with full fallback chain
text, enc = decode_content(raw_bytes)               # (str, "utf-8")

# Fast chain without chardet (UTF-8-sig → UTF-8 → Windows-1252 → ISO-8859-1)
enc = detect_encoding_chain(raw_bytes)              # "windows-1252"
```

`detect_encoding_chain` returns `utf-8-sig` when there is a BOM and, otherwise, the first of UTF-8, Windows-1252 and ISO-8859-1 that decodes the whole content. ISO-8859-1 decodes any byte and ends the chain. `decode_content` follows the same chain after the declared encoding. Both are used internally by the parsers for government CSVs and HTMLs.

## Brazilian Numbers

Parsing of numeric values in the Brazilian format (dot as thousands, comma as decimal).

```python
from agrobr.normalize import parse_numeric_br

parse_numeric_br("1.234,56")     # 1234.56
parse_numeric_br("1234,56")      # 1234.56
parse_numeric_br("500.000,50")   # 500000.5
parse_numeric_br(42)             # 42.0 (int/float passthrough)
parse_numeric_br("-")            # None (missing-data marker)
parse_numeric_br(None)           # None
parse_numeric_br("abc")          # None (invalid returns None)
```

## Quick Reference

| Sub-module | Functions | Data |
|---|---|---|
| `municipalities` | `municipio_para_ibge`, `ibge_para_municipio`, `buscar_municipios`, `coordenada_para_municipio`, `listar_municipios`, `total_municipios` | 5,571 municipalities + centroids |
| `crops` | `normalizar_cultura`, `listar_culturas`, `is_cultura_valida` | 158 variants, 43 canonical |
| `regions` | `normalizar_uf`, `validar_uf`, `uf_para_nome`, `uf_para_regiao`, `uf_para_ibge`, `ibge_para_uf`, `listar_ufs`, `listar_regioes`, `normalizar_municipio`, `normalizar_praca`, `normalizar_bioma` | 27 states, 6 biomes |
| `dates` | `safra_atual`, `normalizar_safra`, `validar_safra`, `safra_para_anos`, `anos_para_safra`, `safra_anterior`, `safra_posterior`, `periodo_safra`, `lista_safras`, `converter_datas` | Jul-Jun crop years; dates from 1900 to 2099 |
| `units` | `converter`, `sacas_para_toneladas`, `toneladas_para_sacas`, `preco_saca_para_tonelada`, `preco_tonelada_para_saca` | sc, ton, bu, @, ha |
| `encoding` | `detect_encoding`, `decode_content`, `detect_encoding_chain` | ISO-8859-1, CP1252, UTF-8 |
| `numeric` | `parse_numeric_br` | BR format (1.234,56) |
