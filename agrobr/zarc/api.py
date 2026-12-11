from __future__ import annotations

import copy
import time
import warnings
from dataclasses import dataclass
from typing import IO, Any, Literal, overload

import duckdb
import pandas as pd

from agrobr import _log, constants, contracts
from agrobr.datasets.deterministic import get_snapshot
from agrobr.exceptions import ContractViolationError, InvalidParameterError
from agrobr.models import MetaInfo
from agrobr.normalize import regions
from agrobr.utils import io as io_utils
from agrobr.utils import result

from . import acquisition, cache, catalog, client, models, parser, query, store

logger = _log.get_logger(__name__)
_STORE_ERRORS = (duckdb.Error, OSError, ValueError, TypeError, KeyError, OverflowError)


@dataclass(frozen=True)
class _Selection:
    frame: pd.DataFrame
    resource: acquisition.HTTPResource
    details: dict[str, Any]
    cache_status: str
    fetch_ms: int
    parse_ms: int


def _guard(as_polars: bool, return_meta: bool, use_cache: bool, kwargs: dict[str, Any]) -> None:
    if kwargs:
        raise InvalidParameterError(f"Argumentos desconhecidos: {sorted(kwargs)}")
    if any(type(flag) is not bool for flag in (as_polars, return_meta, use_cache)):
        raise InvalidParameterError("as_polars, return_meta e use_cache devem ser booleanos")
    if get_snapshot() is not None:
        raise InvalidParameterError(
            "ZARC não suporta deterministic: safra não seleciona revisão histórica"
        )


async def _catalog(use_cache: bool) -> tuple[catalog.Catalog, bool]:
    cached = cache.get_catalog() if use_cache else None
    if cached is not None:
        return cached, True
    captured = await client.discover_catalog()
    if use_cache:
        cache.put_catalog(captured)
    return captured, False


def _culture_available(details: dict[str, Any], selected: query.ZarcQuery, safra: str) -> None:
    if selected.cultura is not None and selected.cultura not in details["cultures"]:
        raise parser._missing_culture(selected.cultura, safra, details["cultures"])


def _tamanho_conferido(resource: acquisition.HTTPResource) -> bool:
    return resource.published_size_bytes == resource.size_bytes


def _conferido(resource: acquisition.HTTPResource, details: dict[str, Any]) -> bool:
    """O pacote só vai para o store, e só é reusado, com o tamanho conferido e com registros."""
    return _tamanho_conferido(resource) and details["source_rows"] > 0


def _cached(
    key: str, selected: query.ZarcQuery, safra: str
) -> tuple[pd.DataFrame, store.Entry] | None:
    try:
        entry = store.lookup(key)
        if entry is None:
            return None
        if not _conferido(entry.details.resource, entry.details.parser):
            raise ValueError("Pacote ZARC do store sem tamanho conferido ou sem registros")
        if (
            entry.safra_recurso != safra
            or entry.details.parser["parser_version"] != parser.PARSER_VERSION
        ):
            raise ValueError("Versão ou safra do cache ZARC incompatível")
        if not isinstance(entry.details.parser["cultures"], dict):
            raise ValueError("Culturas do cache ZARC inválidas")
        frame = store.query(key, selected)
        frame = frame.assign(cod_municipio=regions.cod_municipio(frame["geocodigo"]))
        contracts.validate_dataset(frame, "zoneamento_agricola")
    except (*_STORE_ERRORS, ContractViolationError) as exc:
        logger.warning("zarc_store_read_failed", error=str(exc), error_type=type(exc).__name__)
        return None
    _culture_available(entry.details.parser, selected, safra)
    return frame, entry


def _store_failed(event: str, exc: Exception) -> str:
    logger.warning(event, error=str(exc), error_type=type(exc).__name__)
    return "store_error"


def _gravar(
    key: str, safra: str, resource: acquisition.HTTPResource, target: IO[bytes]
) -> tuple[str, dict[str, Any] | None]:
    """Grava a tábua inteira no store, lote a lote, numa transação só.

    Devolve o status e os detalhes do parser só quando o store serve a revisão;
    sem detalhes, o chamador lê de novo o arquivo com o filtro da consulta.
    """
    if not _tamanho_conferido(resource):
        return "store_skipped", None
    writer = store.Writer(key, safra, resource)
    batches = parser.iter_tabua_risco(
        target, expected_safra=safra, batch_rows=constants.ZARC_STORE_BATCH_ROWS
    )
    try:
        while True:
            try:
                lote = next(batches)
            except StopIteration as done:
                details: dict[str, Any] = done.value
                break
            try:
                aceito = writer.append(lote)
            except _STORE_ERRORS as exc:
                return _store_failed("zarc_store_write_failed", exc), None
            del lote
            if not aceito:
                return "store_miss", None
        if not _conferido(resource, details):
            return "store_skipped", None
        try:
            committed = writer.commit(store.StoredDetails(resource=resource, parser=details))
        except _STORE_ERRORS as exc:
            return _store_failed("zarc_store_write_failed", exc), None
    finally:
        batches.close()
        writer.close()
    return "store_miss", details if committed else None


def _select(
    key: str,
    selected_query: query.ZarcQuery,
    safra: str,
    resource: acquisition.HTTPResource,
    target: IO[bytes],
    use_cache: bool,
) -> tuple[pd.DataFrame, dict[str, Any], str]:
    status = "bypass"
    if use_cache:
        status, details = _gravar(key, safra, resource, target)
        if details is not None:
            _culture_available(details, selected_query, safra)
            try:
                frame = store.query(key, selected_query, resource.sha256)
                return frame, details, status
            except _STORE_ERRORS as exc:
                status = _store_failed("zarc_store_read_failed", exc)
    bundle = parser.parse_tabua_risco_arquivo(target, query=selected_query, expected_safra=safra)
    return bundle.frame, bundle.details, status


async def _load(
    selected: catalog.CatalogResource,
    selected_query: query.ZarcQuery,
    safra: str,
    started: float,
    use_cache: bool,
) -> _Selection:
    key = selected.revision_key()
    cached = _cached(key, selected_query, safra) if use_cache else None
    if cached is not None:
        frame, entry = cached
        details = copy.deepcopy(entry.details.parser)
        details["selected_rows"] = len(frame)
        return _Selection(
            frame,
            entry.details.resource,
            details,
            "store_hit",
            int((time.monotonic() - started) * 1000),
            0,
        )
    io_utils.validate_download_url(
        selected.url, base_url=constants.URLS[constants.Fonte.ZARC]["base"], source="zarc"
    )
    async with client.open_acquisition(selected.url) as (resource, target):
        fetch_ms = int((time.monotonic() - started) * 1000)
        parse_started = time.monotonic()
        frame, details, status = _select(key, selected_query, safra, resource, target, use_cache)
    frame = frame.assign(cod_municipio=regions.cod_municipio(frame["geocodigo"]))
    contracts.validate_dataset(frame, "zoneamento_agricola")
    if resource.published_size_bytes is None:
        aviso = "zarc: tamanho do arquivo não conferido (o servidor não informou o total)"
        details["warnings"].append(aviso)
        warnings.warn(aviso, UserWarning, stacklevel=3)
    details = copy.deepcopy(details)
    details["selected_rows"] = len(frame)
    return _Selection(
        frame,
        resource,
        details,
        status,
        fetch_ms,
        int((time.monotonic() - parse_started) * 1000),
    )


def _metadata(
    frame: pd.DataFrame,
    selected_query: query.ZarcQuery,
    effective_safra: str,
    listing: catalog.Catalog,
    selected: catalog.CatalogResource,
    resource: acquisition.HTTPResource,
    parser_details: dict[str, Any],
    *,
    from_cache: bool,
    catalog_cached: bool,
    cache_status: str,
    fetch_ms: int,
    parse_ms: int,
    use_cache: bool,
) -> MetaInfo:
    details = {
        "resource": resource.model_dump(mode="json"),
        "catalog": {
            "resource": listing.acquisition.model_dump(mode="json"),
            "publication": listing.publication.model_dump(mode="json"),
            "from_cache": catalog_cached,
            "expires_at": cache.expires_at(
                listing.acquisition.received_at, is_catalog=True
            ).isoformat()
            if use_cache
            else None,
        },
        "selected_resource": selected.model_dump(mode="json"),
        "query": selected_query.model_dump(mode="json"),
        "effective_safra": effective_safra,
        "parser": parser_details,
        "cache": {
            "status": cache_status,
            "from_cache": from_cache,
            "enabled": use_cache,
            "ttl_seconds": constants.ZARC_CACHE_TTL_SECONDS,
            "max_revisions": constants.ZARC_STORE_MAX_REVISIONS,
            "storage": constants.ZARC_STORE_FILENAME,
        },
        "coverage": {
            "status": "unknown" if resource.published_size_bytes is None else "size_checked",
            "reason": "no_source_total"
            if resource.published_size_bytes is None
            else "published_size_matches_received",
            "published_size_bytes": resource.published_size_bytes,
            "transactional_snapshot": False,
        },
    }
    meta = result.build_source_meta(
        "zarc",
        resource.final_url,
        "cache" if from_cache else "httpx+csv",
        fetch_ms,
        parse_ms,
        frame,
        parser.PARSER_VERSION,
        schema_version=contracts.get_contract("zoneamento_agricola").version,
        raw_content_hash=resource.sha256,
        source_details=details,
    )
    meta.contract_version = meta.schema_version
    meta.fetched_at = resource.received_at
    meta.fetch_timestamp = resource.received_at
    meta.raw_content_size = resource.size_bytes
    meta.from_cache = from_cache
    meta.validation_warnings = list(parser_details.get("warnings", []))
    if use_cache and cache_status in {"store_hit", "store_miss"}:
        meta.cache_key = selected.revision_key()
        meta.cache_expires_at = cache.expires_at(resource.received_at)
    return meta


@overload
async def zoneamento(
    *,
    produto: str | None = None,
    uf: str | None = None,
    municipio: int | str | None = None,
    safra: str | None = None,
    solo: int | None = None,
    ciclo: int | None = None,
    as_polars: Literal[False] = False,
    return_meta: Literal[False] = False,
    use_cache: bool = True,
    **kwargs: Any,
) -> pd.DataFrame: ...


@overload
async def zoneamento(
    *,
    produto: str | None = None,
    uf: str | None = None,
    municipio: int | str | None = None,
    safra: str | None = None,
    solo: int | None = None,
    ciclo: int | None = None,
    as_polars: Literal[False] = False,
    return_meta: Literal[True],
    use_cache: bool = True,
    **kwargs: Any,
) -> tuple[pd.DataFrame, MetaInfo]: ...


@overload
async def zoneamento(
    *,
    produto: str | None = None,
    uf: str | None = None,
    municipio: int | str | None = None,
    safra: str | None = None,
    solo: int | None = None,
    ciclo: int | None = None,
    as_polars: bool = False,
    return_meta: bool = False,
    use_cache: bool = True,
    **kwargs: Any,
) -> result.DataFrameResult: ...


async def zoneamento(
    *,
    produto: str | None = None,
    uf: str | None = None,
    municipio: int | str | None = None,
    safra: str | None = None,
    solo: int | None = None,
    ciclo: int | None = None,
    as_polars: bool = False,
    return_meta: bool = False,
    use_cache: bool = True,
    **kwargs: Any,
) -> result.DataFrameResult:
    _guard(as_polars, return_meta, use_cache, kwargs)
    selected_query = query.build_query(
        produto=produto, uf=uf, municipio=municipio, safra=safra, solo=solo, ciclo=ciclo
    )
    started = time.monotonic()
    async with cache.acquisition_lock():
        listing, catalog_cached = await _catalog(use_cache)
        effective_safra, selected = listing.select(selected_query.safra)
        loaded = await _load(selected, selected_query, effective_safra, started, use_cache)
        meta = _metadata(
            loaded.frame,
            selected_query,
            effective_safra,
            listing,
            selected,
            loaded.resource,
            loaded.details,
            from_cache=loaded.cache_status == "store_hit",
            catalog_cached=catalog_cached,
            cache_status=loaded.cache_status,
            fetch_ms=loaded.fetch_ms,
            parse_ms=loaded.parse_ms,
            use_cache=use_cache,
        )
    return result.finalize_result(
        loaded.frame,
        meta,
        as_polars=as_polars,
        return_meta=return_meta,
        string_columns=tuple(constants.ZARC_STRING_COLUMNS),
    )


def culturas() -> list[str]:
    return sorted(set(models.CULTURAS_ZARC.values()))


async def safras_disponiveis(*, use_cache: bool = True) -> list[str]:
    _guard(False, False, use_cache, {})
    async with cache.acquisition_lock():
        listing, _ = await _catalog(use_cache)
        return models.extract_safras(listing.resources())
