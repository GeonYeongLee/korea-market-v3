"""Settings-free KRX Symbol and Name Resolution Utilities (`v4/adapters/common/`)."""
from __future__ import annotations

import io
import json
import logging
import os
import re
import urllib.request
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set
from zoneinfo import ZoneInfo

logger = logging.getLogger("korea_market.v4.adapters.common.krx_symbols")
_KST = ZoneInfo("Asia/Seoul")

DEFAULT_NXT_SYMBOLS_PATH: str = "data/metadata/nxt_symbols.json"
DEFAULT_MARKET_MAP_PATH: str = "data/metadata/market_map.json"
_REPO_ROOT = Path(__file__).resolve().parents[3]

_symbol_to_name: Dict[str, str] = {}
_name_to_symbol: Dict[str, str] = {}
_nxt_symbols: Set[str] = set()
_nxt_loaded: bool = False


def _clean_name(name: str) -> str:
    return re.sub(r"\s{2,}.*$", "", name).strip()


def _metadata_candidates(filename: str, data_dir: Optional[Path | str] = None, explicit_path: Optional[Path | str] = None) -> List[Path]:
    cands: List[Path] = []
    if explicit_path:
        cands.append(Path(explicit_path))
    if data_dir:
        d_path = Path(data_dir)
        cands.append(d_path / "metadata" / filename)
        cands.append(d_path.parent / "metadata" / filename)
    cands.append(_REPO_ROOT / "data" / "metadata" / filename)
    cands.append(Path("data") / "metadata" / filename)
    return cands


def load_market_map(
    path: Optional[str | Path] = None,
    *,
    data_dir: Optional[str | Path] = None,
) -> Dict[str, str]:
    """Loads symbol-to-cleaned-name mapping from explicit path or metadata directories."""
    seen: Set[Path] = set()
    for p in _metadata_candidates("market_map.json", data_dir=data_dir, explicit_path=path):
        if p in seen:
            continue
        seen.add(p)
        if p.exists():
            try:
                with open(p, "r", encoding="utf-8") as f:
                    data = json.load(f)
                mapping: Dict[str, str] = {}
                for code, info in data.items():
                    if isinstance(info, dict) and "name" in info:
                        mapping[code] = _clean_name(str(info["name"]))
                    elif isinstance(info, str):
                        mapping[code] = _clean_name(info)
                if mapping:
                    return mapping
            except Exception as exc:
                logger.debug("Failed to read local symbols from %s: %s", p, exc)
    return {}


def refresh_krx_symbols(
    force_download: bool = False,
    *,
    data_dir: Optional[str | Path] = None,
    map_path: Optional[str | Path] = None,
) -> Dict[str, str]:
    """Loads KRX master symbols from KIS download or local metadata fallback."""
    global _symbol_to_name, _name_to_symbol
    downloaded: Dict[str, str] = {}
    if force_download or not _symbol_to_name:
        for market, url in (
            ("KOSPI", "https://new.real.download.dws.co.kr/common/master/kospi_code.mst.zip"),
            ("KOSDAQ", "https://new.real.download.dws.co.kr/common/master/kosdaq_code.mst.zip"),
        ):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=5) as resp:
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                    content = z.read(z.namelist()[0]).decode("cp949", errors="ignore")
                    for line in content.splitlines():
                        code = line[:9].strip()
                        if len(code) == 6 and code.isdigit():
                            downloaded[code] = _clean_name(line[21:60].strip())
            except Exception as exc:
                logger.debug("Could not download %s master: %s", market, exc)
    if not downloaded:
        downloaded = load_market_map(path=map_path, data_dir=data_dir)
    if downloaded:
        _symbol_to_name = downloaded
        _name_to_symbol = {name: code for code, name in downloaded.items()}
    return _symbol_to_name


def get_krx_name_map() -> Dict[str, str]:
    if not _symbol_to_name:
        refresh_krx_symbols()
    return _symbol_to_name


def get_krx_code_map() -> Dict[str, str]:
    if not _name_to_symbol:
        get_krx_name_map()
    return _name_to_symbol


def get_name_by_symbol(symbol: str, default: Optional[str] = None) -> str:
    return get_krx_name_map().get(symbol, default if default is not None else symbol)


def get_symbol_by_name(name: str) -> Optional[str]:
    return get_krx_code_map().get(name.strip())


def refresh_nxt_symbols(
    force_download: bool = False,
    *,
    data_dir: Optional[str | Path] = None,
) -> Set[str]:
    """Loads Nextrade (NXT) tradable stock codes from daily local JSON cache or KIS master files."""
    global _nxt_symbols, _nxt_loaded
    if not force_download and _nxt_loaded:
        return set(_nxt_symbols)

    today_str = datetime.now(_KST).strftime("%Y%m%d")
    cands = _metadata_candidates("nxt_symbols.json", data_dir=data_dir)
    cached_fallback: Set[str] = set()
    for p in cands:
        if p.exists():
            try:
                payload = json.loads(p.read_text(encoding="utf-8"))
                syms = {str(s).strip() for s in payload.get("symbols", []) if str(s).strip()}
                if syms:
                    cached_fallback = syms
                    if not force_download and payload.get("date") == today_str:
                        _nxt_symbols = syms
                        _nxt_loaded = True
                        return set(_nxt_symbols)
                    break
            except Exception as exc:
                logger.debug("Failed reading NXT cache %s: %s", p, exc)

    downloaded: Set[str] = set()
    for market, url in (
        ("NXT_KOSPI", "https://new.real.download.dws.co.kr/common/master/nxt_kospi_code.mst.zip"),
        ("NXT_KOSDAQ", "https://new.real.download.dws.co.kr/common/master/nxt_kosdaq_code.mst.zip"),
    ):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=3) as resp:
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
                content = z.read(z.namelist()[0]).decode("cp949", errors="ignore")
                for line in content.splitlines():
                    code = line[:9].strip()
                    if len(code) == 6 and code.isdigit():
                        downloaded.add(code)
        except Exception as exc:
            logger.debug("Could not download %s master: %s", market, exc)

    if downloaded:
        _nxt_symbols = downloaded
        _nxt_loaded = True
        for p in cands:
            try:
                if p.parent.exists():
                    tmp_p = p.with_suffix(".tmp")
                    tmp_p.write_text(json.dumps({"date": today_str, "symbols": sorted(downloaded)}), encoding="utf-8")
                    os.replace(tmp_p, p)
                    break
            except Exception as exc:
                logger.debug("Could not persist NXT cache %s: %s", p, exc)
    elif cached_fallback:
        _nxt_symbols = cached_fallback
        _nxt_loaded = True
    else:
        _nxt_loaded = True
    return set(_nxt_symbols)


def get_nxt_symbols(*, data_dir: Optional[str | Path] = None) -> Set[str]:
    if not _nxt_loaded:
        return refresh_nxt_symbols(data_dir=data_dir)
    return set(_nxt_symbols)


def load_nxt_symbol_set(nxt_file: Optional[str | Path] = DEFAULT_NXT_SYMBOLS_PATH) -> Optional[Set[str]]:
    if not nxt_file or not os.path.exists(nxt_file):
        return None
    try:
        raw = json.loads(Path(nxt_file).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            if "symbols" in raw and isinstance(raw["symbols"], list):
                return {str(s).strip() for s in raw["symbols"] if str(s).strip()}
            return {str(k).strip() for k, v in raw.items() if v and str(k).strip()}
        if isinstance(raw, list):
            return {str(s).strip() for s in raw if str(s).strip()}
    except Exception as exc:
        logger.warning("Failed to load NXT symbols from %s: %s", nxt_file, exc)
    return None
