"""
JSON-file persistence for local development when MongoDB is unavailable.

Implements a small subset of pymongo collection APIs used by server.py.
"""
from __future__ import annotations

import json
import threading
import uuid
from copy import deepcopy
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

class _UpdateResult:
    def __init__(self, matched: int = 0, modified: int = 0, upserted_id: Any = None):
        self.matched_count = matched
        self.modified_count = modified
        self.upserted_id = upserted_id


class _DeleteResult:
    def __init__(self, deleted: int = 0):
        self.deleted_count = deleted


class LocalCursor:
    def __init__(self, docs: List[Dict[str, Any]]):
        self._docs = docs

    def sort(self, key_or_list, direction=None):
        if not self._docs:
            return self
        if isinstance(key_or_list, list):
            field = key_or_list[0][0]
            reverse = key_or_list[0][1] == -1
        else:
            field = key_or_list
            reverse = direction == -1

        def sort_key(d):
            v = d.get(field)
            if v is None:
                return ""
            return v

        self._docs = sorted(self._docs, key=sort_key, reverse=reverse)
        return self

    def limit(self, n: int):
        self._docs = self._docs[:n]
        return self

    def __iter__(self):
        return iter(self._docs)


def _matches(doc: Dict[str, Any], filt: Optional[Dict[str, Any]]) -> bool:
    if not filt:
        return True
    for key, cond in filt.items():
        val = doc.get(key)
        if isinstance(cond, dict):
            if "$ne" in cond and val == cond["$ne"]:
                return False
            if "$gt" in cond:
                try:
                    if not (float(val) > float(cond["$gt"])):
                        return False
                except (TypeError, ValueError):
                    return False
            if "$gte" in cond:
                try:
                    if not (str(val) >= str(cond["$gte"])):
                        return False
                except (TypeError, ValueError):
                    return False
            if "$lt" in cond:
                try:
                    if not (str(val) < str(cond["$lt"])):
                        return False
                except (TypeError, ValueError):
                    return False
            if "$lte" in cond:
                try:
                    if not (str(val) <= str(cond["$lte"])):
                        return False
                except (TypeError, ValueError):
                    return False
            if "$in" in cond and val not in cond["$in"]:
                return False
        elif val != cond:
            return False
    return True


def _project(doc: Dict[str, Any], projection: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not projection:
        return doc
    if projection.get("_id") == 0:
        out = {k: v for k, v in doc.items() if k != "_id"}
    else:
        out = dict(doc)
    return out


class LocalCollection:
    def __init__(self, path: Path):
        self._path = path
        self._lock = threading.RLock()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if not self._path.exists():
            self._write([])

    def _read(self) -> List[Dict[str, Any]]:
        with self._lock:
            try:
                raw = self._path.read_text(encoding="utf-8")
                data = json.loads(raw) if raw.strip() else []
                return data if isinstance(data, list) else []
            except (json.JSONDecodeError, OSError):
                return []

    def _write(self, docs: List[Dict[str, Any]]) -> None:
        with self._lock:
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(json.dumps(docs, indent=2, default=str), encoding="utf-8")
            tmp.replace(self._path)

    def find(self, filt: Optional[Dict[str, Any]] = None, projection: Optional[Dict[str, Any]] = None):
        docs = [_project(d, projection) for d in self._read() if _matches(d, filt)]
        return LocalCursor(docs)

    def find_one(self, filt: Optional[Dict[str, Any]] = None, projection: Optional[Dict[str, Any]] = None):
        for doc in self.find(filt, projection):
            return doc
        return None

    def insert_one(self, doc: Dict[str, Any]):
        docs = self._read()
        new_doc = deepcopy(doc)
        if "_id" not in new_doc:
            new_doc["_id"] = str(uuid.uuid4())
        docs.append(new_doc)
        self._write(docs)
        return _UpdateResult(upserted_id=new_doc["_id"])

    def update_one(self, filt: Dict[str, Any], update: Dict[str, Any], upsert: bool = False):
        docs = self._read()
        matched = 0
        modified = 0
        for i, doc in enumerate(docs):
            if _matches(doc, filt):
                matched += 1
                if "$set" in update:
                    docs[i] = {**doc, **update["$set"]}
                    modified += 1
                break
        if matched == 0 and upsert and "$set" in update:
            new_doc = deepcopy(update["$set"])
            for key, val in filt.items():
                new_doc.setdefault(key, val)
            docs.append(new_doc)
            modified = 1
            matched = 1
        if modified:
            self._write(docs)
        return _UpdateResult(matched=matched, modified=modified)

    def delete_one(self, filt: Dict[str, Any]):
        docs = self._read()
        out = []
        deleted = 0
        for doc in docs:
            if deleted == 0 and _matches(doc, filt):
                deleted = 1
                continue
            out.append(doc)
        if deleted:
            self._write(out)
        return _DeleteResult(deleted)

    def delete_many(self, filt: Optional[Dict[str, Any]] = None):
        if not filt:
            n = len(self._read())
            self._write([])
            return _DeleteResult(n)
        docs = self._read()
        kept = [d for d in docs if not _matches(d, filt)]
        deleted = len(docs) - len(kept)
        self._write(kept)
        return _DeleteResult(deleted)

    def count_documents(self, filt: Optional[Dict[str, Any]] = None) -> int:
        return sum(1 for _ in self.find(filt))

    def aggregate(self, pipeline: List[Dict[str, Any]]) -> Iterable[Dict[str, Any]]:
        docs = self._read()
        for stage in pipeline:
            if "$match" in stage:
                docs = [d for d in docs if _matches(d, stage["$match"])]
            elif "$group" in stage:
                group = stage["$group"]
                if group.get("_id") is None:
                    agg: Dict[str, Any] = {"_id": None}
                    matched = docs
                    for key, expr in group.items():
                        if key == "_id":
                            continue
                        if isinstance(expr, dict) and "$sum" in expr:
                            field = expr["$sum"].get("$toInt", expr["$sum"])
                            if isinstance(field, str) and field.startswith("$"):
                                field = field[1:]
                            total = 0
                            for d in matched:
                                try:
                                    total += int(d.get(field, 0) or 0)
                                except (TypeError, ValueError):
                                    pass
                            agg[key] = total
                        elif isinstance(expr, dict) and "$avg" in expr:
                            inner = expr["$avg"]
                            field = inner.get("$toDouble", inner) if isinstance(inner, dict) else inner
                            if isinstance(field, str) and field.startswith("$"):
                                field = field[1:]
                            vals = []
                            for d in matched:
                                try:
                                    v = float(d.get(field, 0) or 0)
                                    if v:
                                        vals.append(v)
                                except (TypeError, ValueError):
                                    pass
                            agg[key] = sum(vals) / len(vals) if vals else 0
                        elif isinstance(expr, dict) and "$max" in expr:
                            field = expr["$max"].get("$toDouble", expr["$max"])
                            if isinstance(field, str) and field.startswith("$"):
                                field = field[1:]
                            vals = [float(d.get(field, 0) or 0) for d in matched]
                            agg[key] = max(vals) if vals else 0
                        elif isinstance(expr, dict) and "$min" in expr:
                            field = expr["$min"].get("$toDouble", expr["$min"])
                            if isinstance(field, str) and field.startswith("$"):
                                field = field[1:]
                            vals = [float(d.get(field, 0) or 0) for d in matched if d.get(field)]
                            agg[key] = min(vals) if vals else 0
                    return [agg] if matched or True else []
        return []


class LocalDatabase:
    def __init__(self, data_dir: Path):
        self._dir = data_dir
        self._dir.mkdir(parents=True, exist_ok=True)

    def __getitem__(self, name: str) -> LocalCollection:
        return LocalCollection(self._dir / f"{name}.json")
