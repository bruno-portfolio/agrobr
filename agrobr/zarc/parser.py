from __future__ import annotations

import csv
import hashlib
import io
import json
from collections import Counter
from collections.abc import Collection, Generator
from dataclasses import dataclass
from typing import IO, TYPE_CHECKING, Any

import pandas as pd
import pydantic

from agrobr import _log, constants
from agrobr.exceptions import InvalidParameterError, ParseError
from agrobr.normalize.encoding import detect_encoding_chain_stream

from . import models
from ._buffers import ZarcBuffers

if TYPE_CHECKING:
    import numpy as np

    from .query import ZarcQuery

    _Fatores = dict[str, tuple[np.ndarray, list[Any]]]

logger = _log.get_logger(__name__)
PARSER_VERSION = 2
_PAR_SAFRA = "SafraIni/SafraFin"
_POSICAO_RISCO = {name: index for index, name in enumerate(models.DEC_COLS)}
_COLUNA_CSV = {output: name for name, output in constants.ZARC_CSV_TO_OUTPUT.items()}


@dataclass(frozen=True)
class ZarcParsedTable:
    frame: pd.DataFrame
    details: dict[str, Any]


def _fail(reason: str) -> ParseError:
    return ParseError(source="zarc", parser_version=PARSER_VERSION, reason=reason)


def _normalize_cultura(value: object) -> str:
    return models.normalize_cultura(value)


def _header(reader: Any) -> list[str]:
    try:
        headers: list[str] = next(reader)
    except StopIteration as exc:
        raise _fail("CSV sem cabeçalho") from exc
    if len(headers) != len(set(headers)):
        raise _fail("Cabeçalho CSV com nomes duplicados")
    missing = set(constants.ZARC_CSV_COLUMNS) - set(headers)
    extra = set(headers) - set(constants.ZARC_CSV_COLUMNS)
    if missing or extra:
        raise _fail(f"Cabeçalho: colunas ausentes {sorted(missing)}; extras {sorted(extra)}")
    return headers


def _record(values: dict[str, Any], index: int, line: int) -> models.ZarcRecord:
    try:
        return models.ZarcRecord.model_validate(values)
    except pydantic.ValidationError as exc:
        errors = []
        for error in exc.errors(include_url=False, include_input=False):
            location = error["loc"]
            field = ".".join(str(part) for part in location) or "SafraIni/Fin"
            if location and location[0] == "riscos" and len(location) > 1:
                field = f"dec{int(location[1]) + 1}"
            errors.append(f"{field}: {error['msg']}")
        raise _fail(f"Registro {index}, linha física {line}: {'; '.join(errors)}") from exc


def _matches(record: models.ZarcRecord, culture: str, query: ZarcQuery | None) -> bool:
    if query is None:
        return True
    if query.cultura is not None and culture != query.cultura:
        return False
    if query.uf is not None and record.uf != query.uf:
        return False
    if query.solo is not None and record.solo_codigo != query.solo:
        return False
    if query.ciclo is not None and record.ciclo_codigo != query.ciclo:
        return False
    return query.municipio is None or record.geocodigo == query.municipio


def _fingerprint(headers: list[str]) -> dict[str, Any]:
    structure = {"headers": headers, "delimiter": ";", "version": 1, "parser_version": 2}
    raw = json.dumps(structure, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return {"algorithm": "sha256", **structure, "sha256": hashlib.sha256(raw.encode()).hexdigest()}


def _expected(record: models.ZarcRecord, season: str | None, index: int) -> None:
    if season is None:
        return
    observed = (
        "perene" if record.safra_inicio == "" else f"{record.safra_inicio}/{record.safra_fim}"
    )
    if season != observed:
        raise _fail(f"Registro {index}: safra publicada {observed!r} difere do recurso {season!r}")


def _missing_culture(
    culture: str, expected_safra: str | None, cultures: Collection[str]
) -> InvalidParameterError:
    hint = ""
    if expected_safra != "perene" and culture in models.CULTURAS_PERENES:
        hint = f"; {culture!r} está na tábua perene: use safra='perene'"
    elif culture in models.SAFRAS_POR_CULTURA:
        first, last = models.SAFRAS_POR_CULTURA[culture]
        seasons = f"na safra {first}" if first == last else f"nas safras {first} a {last}"
        hint = f"; {culture!r} aparece {seasons} (tábuas publicadas até 23/09/2026)"
    hint += _renamed_hint(culture, cultures)
    return InvalidParameterError(
        f"Cultura {culture!r} não encontrada na tábua; aliases disponíveis: {sorted(cultures)}{hint}"
    )


def _renamed_hint(culture: str, cultures: Collection[str]) -> str:
    renamed = models.RENOMEACOES_2024_2025
    equivalents = [
        f"{new!r} com {column} {value!r}"
        for old, (new, column, value) in renamed.items()
        if old == culture and new in cultures
    ] + [repr(old) for old, (new, _, _) in renamed.items() if new == culture and old in cultures]
    if not equivalents:
        return ""
    return (
        f"; nesta tábua, a mesma cultura sai como {' e '.join(equivalents)} "
        "(o ZARC renomeou as culturas na safra 2024/2025)"
    )


@dataclass
class _Varredura:
    buffers: ZarcBuffers
    distributions: list[Counter[int | None]]
    cultures: Counter[str]
    seasons: Counter[str]
    culture_cache: dict[str, str]
    vistos: dict[str, dict[str, Any]]
    safras: dict[tuple[str, str], str]
    source_rows: int = 0
    blank_lines: int = 0
    pending: int = 0
    selected_rows: int = 0


def _pedacos(reader: Any) -> Generator[tuple[list[list[str]], list[int]], None, None]:
    """Entrega os registros em pedaços, com a linha física de cada um.

    Em erro de leitura, entrega antes o pedaço parcial e só então repropaga a exceção, para
    que um registro inválido anterior ao defeito de CSV continue sendo o erro levantado.
    """
    rows: list[list[str]] = []
    lines: list[int] = []
    try:
        for row in reader:
            rows.append(row)
            lines.append(reader.line_num)
            if len(rows) == constants.ZARC_PARSE_CHUNK_ROWS:
                yield rows, lines
                rows, lines = [], []
    except (csv.Error, UnicodeError):
        yield rows, lines
        raise
    if rows:
        yield rows, lines


def _por_registro(
    estado: _Varredura,
    rows: list[list[str]],
    lines: list[int],
    headers: list[str],
    query: ZarcQuery | None,
    expected_safra: str | None,
    batch_rows: int | None,
) -> Generator[pd.DataFrame, None, None]:
    identity = [
        (index, constants.ZARC_CSV_TO_OUTPUT[name])
        for index, name in enumerate(headers)
        if name not in models.DEC_COLS
    ]
    risks = [headers.index(name) for name in models.DEC_COLS]
    for row, line in zip(rows, lines, strict=True):
        estado.source_rows += 1
        if not row:
            estado.blank_lines += 1
            continue
        if len(row) != len(headers):
            raise _fail(
                f"Registro {estado.source_rows}, linha física {line}: largura {len(row)}, esperada {len(headers)}"
            )
        values: dict[str, Any] = {name: row[index] for index, name in identity}
        values["riscos"] = tuple(row[index] for index in risks)
        record = _record(values, estado.source_rows, line)
        _expected(record, expected_safra, estado.source_rows)
        culture = estado.culture_cache.get(record.cultura_original)
        if culture is None:
            culture = models.normalize_cultura(record.cultura_original)
            estado.culture_cache[record.cultura_original] = culture
        season = models.derive_safra(record.safra_inicio, record.safra_fim)
        estado.cultures[culture] += 1
        estado.seasons[season] += 1
        for distribution, value in zip(estado.distributions, record.riscos, strict=True):
            distribution[value] += 1
        if _matches(record, culture, query):
            estado.buffers.append(record, culture, season, estado.source_rows)
            estado.pending += 1
            if estado.pending == batch_rows:
                yield estado.buffers.frame()
                estado.selected_rows += estado.pending
                estado.buffers = ZarcBuffers()
                estado.pending = 0


def _fatorar(rows: list[list[str]], headers: list[str]) -> _Fatores | None:
    if set(map(len, rows)) != {len(headers)}:
        return None
    fatores: _Fatores = {}
    for name, column in zip(headers, zip(*rows, strict=True), strict=True):
        if "\0" in "".join(column):
            return None
        codes, uniques = pd.factorize(pd.Series(column, dtype=object))
        fatores[name] = (codes, uniques.tolist())
    starts, start_values = fatores["SafraIni"]
    ends, end_values = fatores["SafraFin"]
    width = len(end_values)
    codes, pairs = pd.factorize(starts * width + ends)
    fatores[_PAR_SAFRA] = (
        codes,
        [(start_values[pair // width], end_values[pair % width]) for pair in pairs.tolist()],
    )
    return fatores


def _certificar(estado: _Varredura, fatores: _Fatores, expected_safra: str | None) -> bool:
    """Valida pelo modelo os valores distintos ainda não vistos, em registros sintéticos.

    Cada registro sintético leva um valor novo de cada coluna (o par de safra conta como uma
    coluna); só os valores de um registro aceito entram em `vistos`/`safras`.
    """
    candidatos: dict[str, list[Any]] = {}
    rodadas = 0
    for name, (_, uniques) in fatores.items():
        if name in ("SafraIni", "SafraFin"):
            continue
        vistos: Collection[Any] = estado.safras if name == _PAR_SAFRA else estado.vistos[name]
        novos = [value for value in uniques if value not in vistos]
        rodadas = max(rodadas, len(novos))
        candidatos[name] = novos or uniques[:1]
    for rodada in range(rodadas):
        lexemas = {name: novos[rodada % len(novos)] for name, novos in candidatos.items()}
        pair = lexemas.pop(_PAR_SAFRA)
        lexemas["SafraIni"], lexemas["SafraFin"] = pair
        values: dict[str, Any] = {
            constants.ZARC_CSV_TO_OUTPUT[name]: lexema
            for name, lexema in lexemas.items()
            if name not in _POSICAO_RISCO
        }
        values["riscos"] = tuple(lexemas[name] for name in models.DEC_COLS)
        try:
            record = _record(values, 0, 0)
            _expected(record, expected_safra, 0)
        except ParseError:
            return False
        for name, lexema in lexemas.items():
            estado.vistos[name].setdefault(
                lexema,
                record.riscos[_POSICAO_RISCO[name]]
                if name in _POSICAO_RISCO
                else getattr(record, constants.ZARC_CSV_TO_OUTPUT[name]),
            )
        estado.safras.setdefault(pair, models.derive_safra(*pair))
    return True


def _contagens(codes: np.ndarray) -> list[int]:
    return pd.Series(codes).value_counts(sort=False).sort_index().tolist()


def _contar(estado: _Varredura, fatores: _Fatores) -> None:
    codes, labels = fatores["Nome_cultura"]
    for label, count in zip(labels, _contagens(codes), strict=True):
        culture = estado.culture_cache.get(label)
        if culture is None:
            culture = models.normalize_cultura(label)
            estado.culture_cache[label] = culture
        estado.cultures[culture] += count
    codes, pairs = fatores[_PAR_SAFRA]
    for pair, count in zip(pairs, _contagens(codes), strict=True):
        estado.seasons[estado.safras[pair]] += count
    for name, distribution in zip(models.DEC_COLS, estado.distributions, strict=True):
        codes, labels = fatores[name]
        vistos = estado.vistos[name]
        for label, count in zip(labels, _contagens(codes), strict=True):
            distribution[vistos[label]] += count


def _selecao(estado: _Varredura, fatores: _Fatores, query: ZarcQuery | None) -> np.ndarray | None:
    if query is None:
        return None
    criterios: list[tuple[str, object, dict[str, Any]]] = [
        ("Nome_cultura", query.cultura, estado.culture_cache),
        ("UF", query.uf, estado.vistos["UF"]),
        ("Cod_Solo", query.solo, estado.vistos["Cod_Solo"]),
        ("Cod_Ciclo", query.ciclo, estado.vistos["Cod_Ciclo"]),
        ("geocodigo", query.municipio, estado.vistos["geocodigo"]),
    ]
    selecao: np.ndarray | None = None
    for name, wanted, conversao in criterios:
        if wanted is None:
            continue
        codes, labels = fatores[name]
        hits = pd.Series([conversao[label] == wanted for label in labels], dtype=bool)
        hits_codes = hits.to_numpy()[codes]
        selecao = hits_codes if selecao is None else selecao & hits_codes
    return selecao


def _conversoes(estado: _Varredura, fatores: _Fatores) -> dict[str, tuple[str, list[Any]]]:
    conversoes: dict[str, tuple[str, list[Any]]] = {
        "cultura": (
            "Nome_cultura",
            [estado.culture_cache[label] for label in fatores["Nome_cultura"][1]],
        ),
        "safra": (_PAR_SAFRA, [estado.safras[pair] for pair in fatores[_PAR_SAFRA][1]]),
    }
    for name in (*constants.ZARC_STRING_COLUMNS, *constants.ZARC_INTEGER_COLUMNS):
        if name not in conversoes and name != "registro_origem":
            source = _COLUNA_CSV[name]
            vistos = estado.vistos[source]
            conversoes[name] = (source, [vistos[label] for label in fatores[source][1]])
    return conversoes


def _anexar(
    estado: _Varredura, fatores: _Fatores, selecao: np.ndarray | None, batch_rows: int | None
) -> Generator[pd.DataFrame, None, None]:
    total = len(fatores["Nome_cultura"][0])
    origem = pd.RangeIndex(estado.source_rows + 1, estado.source_rows + total + 1).to_numpy()
    estado.source_rows += total
    if selecao is not None:
        if not selecao.any():
            return
        origem = origem[selecao]
    conversoes = _conversoes(estado, fatores)
    codigos = {
        name: fatores[source][0] if selecao is None else fatores[source][0][selecao]
        for name, (source, _) in conversoes.items()
    }
    inicio = 0
    while inicio < len(origem):
        fim = len(origem) if batch_rows is None else inicio + batch_rows - estado.pending
        trecho = slice(inicio, fim)
        strings = estado.buffers.strings
        text: dict[str, list[str]] = {}
        integers: dict[str, np.ndarray] = {"registro_origem": origem[trecho]}
        for name, (_, table) in conversoes.items():
            if name in estado.buffers.text:
                table = [strings.setdefault(value, value) for value in table]
                text[name] = (
                    pd.Series(table, dtype=object).to_numpy()[codigos[name][trecho]].tolist()
                )
            else:
                integers[name] = pd.Series(table, dtype=object).to_numpy()[codigos[name][trecho]]
        estado.buffers.extend(text, integers)
        estado.pending += len(origem[trecho])
        inicio = fim
        if estado.pending == batch_rows:
            yield estado.buffers.frame()
            estado.selected_rows += estado.pending
            estado.buffers = ZarcBuffers()
            estado.pending = 0


def _scan(
    reader: Any,
    headers: list[str],
    query: ZarcQuery | None,
    expected_safra: str | None,
    batch_rows: int | None,
) -> Generator[pd.DataFrame, None, dict[str, Any]]:
    estado = _Varredura(
        ZarcBuffers(),
        [Counter() for _ in models.DEC_COLS],
        Counter(),
        Counter(),
        {},
        {name: {} for name in headers},
        {},
    )
    for rows, lines in _pedacos(reader):
        fatores = _fatorar(rows, headers)
        if fatores is None or not _certificar(estado, fatores, expected_safra):
            yield from _por_registro(
                estado, rows, lines, headers, query, expected_safra, batch_rows
            )
        else:
            _contar(estado, fatores)
            yield from _anexar(estado, fatores, _selecao(estado, fatores, query), batch_rows)
        del rows, lines, fatores
    cultures = estado.cultures
    if query is not None and query.cultura is not None and query.cultura not in cultures:
        raise _missing_culture(query.cultura, expected_safra, cultures)
    estado.selected_rows += estado.pending
    if estado.pending or batch_rows is None:
        yield estado.buffers.frame()
    source_rows = estado.source_rows
    details = {
        "parser_version": PARSER_VERSION,
        "layout_fingerprint": _fingerprint(headers),
        "source_rows": source_rows,
        "validated_rows": source_rows - estado.blank_lines,
        "csv_records_read": source_rows,
        "selected_rows": estado.selected_rows,
        "blank_physical_lines": estado.blank_lines,
        "physical_lines": reader.line_num,
        "eof_reached": True,
        "risk_statistics": {
            name: {
                "values": {
                    str(value): count for value, count in distribution.items() if value is not None
                },
                "empty_count": distribution[None],
                "zero_count": distribution[0],
            }
            for name, distribution in zip(models.DEC_COLS, estado.distributions, strict=True)
        },
        "cultures": dict(cultures),
        "culturas_observadas": sorted(cultures),
        "seasons": dict(estado.seasons),
        "expected_resource_season": expected_safra,
        "origin_position": {
            "base": 1,
            "scope": "CSV body SHA256",
            "assigned_before_filter": True,
            "blank_physical_lines_excluded": False,
        },
        "multiplicity": "all occurrences preserved; semantic uniqueness not asserted",
        "warnings": [] if source_rows else ["CSV com cabeçalho íntegro e sem registros"],
    }
    return details


def iter_tabua_risco(
    stream: IO[bytes],
    *,
    query: ZarcQuery | None = None,
    expected_safra: str | None = None,
    batch_rows: int | None = None,
) -> Generator[pd.DataFrame, None, dict[str, Any]]:
    """Entrega quadros de até `batch_rows` linhas e devolve os detalhes no `return`; não fecha `stream`."""
    if batch_rows is not None and batch_rows < 1:
        raise InvalidParameterError(f"batch_rows deve ser ao menos 1: {batch_rows!r}")
    if stream.seek(0, io.SEEK_END) == 0:
        raise _fail("CSV sem bytes")
    encoding = detect_encoding_chain_stream(stream)
    stream.seek(0)
    text = io.TextIOWrapper(stream, encoding=encoding, newline="")
    try:
        reader = csv.reader(text, delimiter=";", strict=True)
        details = yield from _scan(reader, _header(reader), query, expected_safra, batch_rows)
    except (csv.Error, UnicodeError, LookupError) as exc:
        raise _fail(f"CSV inválido: {type(exc).__name__}") from exc
    finally:
        text.detach()
    details["encoding"] = encoding
    logger.info(
        "zarc_parse_ok", records=details["selected_rows"], validated=details["validated_rows"]
    )
    return details


def parse_tabua_risco_arquivo(
    stream: IO[bytes], *, query: ZarcQuery | None = None, expected_safra: str | None = None
) -> ZarcParsedTable:
    batches = iter_tabua_risco(stream, query=query, expected_safra=expected_safra)
    frames: list[pd.DataFrame] = []
    while True:
        try:
            frames.append(next(batches))
        except StopIteration as done:
            return ZarcParsedTable(frames[0], done.value)


def parse_tabua_risco_bundle(
    content: bytes, *, query: ZarcQuery | None = None, expected_safra: str | None = None
) -> ZarcParsedTable:
    return parse_tabua_risco_arquivo(
        io.BytesIO(content), query=query, expected_safra=expected_safra
    )


def parse_tabua_risco(content: bytes) -> pd.DataFrame:
    return parse_tabua_risco_bundle(content).frame
